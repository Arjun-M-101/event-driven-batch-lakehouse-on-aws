"""Bronze -> Silver: validate every row, judge the file, write Silver only if it passed.

The rules live in transform_logic.py so they can be unit-tested without Spark.
Rows are never collected onto the driver; only small counters are.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

import boto3
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.storagelevel import StorageLevel

from api_client import fetch_category_metadata
from category_enrichment import parse_category_api_response
from lakehouse_tables import SILVER_COLUMNS, write_silver
from s3_files import categories_uri, category_name, read_categories, write_json
from transform_logic import (
    DEDUPE_ORDER,
    data_quality_report,
    detect_schema_drift,
    extract_region_from_filename,
    file_quality,
    validate_and_clean_row,
)

# Spark does not have to read the data once more just to guess these types.
CLEAN_SCHEMA = ", ".join(f"{name} {'STRING' if kind == 'DATE' else kind}"
                         for name, kind in SILVER_COLUMNS.items() if name != "category_name")


def _refresh_categories(args: dict) -> dict[int, str]:
    """Newest names from the YouTube API; the last good copy in S3 if that fails."""
    try:
        secret = boto3.client("secretsmanager").get_secret_value(SecretId=args["YOUTUBE_API_KEY_SECRET_NAME"])
        rows = parse_category_api_response(fetch_category_metadata(secret["SecretString"].strip()))
        if rows:
            write_json(categories_uri(args), rows)
            return {int(row["category_id"]): row["category_title"] for row in rows}
    except Exception as error:  # noqa: BLE001 - the fallback is intentional
        print(f"WARNING: YouTube category API refresh failed: {error}")
    return read_categories(args)


def _validate(row: dict) -> tuple[str, str, str]:
    """(source file, "clean" or the reason it was rejected, the row as JSON)."""
    source_file = row["_source_file"]
    region = extract_region_from_filename(source_file)
    result = validate_and_clean_row(row, region)
    payload = dict(result.row, source_file=source_file)
    if result.valid:
        return source_file, "clean", json.dumps(payload, default=str)
    payload.update(region=region, quarantine_reason=result.reason)
    return source_file, result.reason, json.dumps(payload, default=str)


def _read_bronze(spark, input_path: str) -> DataFrame:
    # A CSV with line breaks inside quotes cannot be split, so Spark reads each
    # file in one task. Spreading the rows afterwards lets every core validate.
    return (spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(input_path)
            .withColumn("_source_file", F.input_file_name())
            .repartition(max(4, spark.sparkContext.defaultParallelism)))


def _as_text(frame: DataFrame) -> DataFrame:
    return frame.select(*[F.col(name).cast("string") for name in frame.columns])


def run(spark, args: dict) -> dict:
    bronze_file = args["BRONZE_FILE"].strip()
    root = args["BRONZE_PATH"].rstrip("/")
    # BRONZE_FILE is the full object key. With no key (the daily backstop) read
    # only the Bronze files, not the whole bucket.
    input_path = f"{root}/{bronze_file}" if bronze_file else f"{root}/bronze/youtube/*.csv"
    print(f"Reading Bronze: {input_path}")
    bronze = _read_bronze(spark, input_path)

    drift = detect_schema_drift([name for name in bronze.columns if name != "_source_file"])
    if drift["drift_detected"]:
        print(f"WARNING: SCHEMA_DRIFT detected: {json.dumps(drift)}")
    if drift["missing_required_columns"]:
        raise RuntimeError(f"Bronze file at {input_path} is missing required columns: "
                           f"{drift['missing_required_columns']} - refusing to process.")

    validated = bronze.rdd.map(lambda row: _validate(row.asDict(recursive=True))).persist(StorageLevel.MEMORY_AND_DISK)
    # One pass over the file gives every count the report needs.
    counts = validated.map(lambda item: item[:2]).countByValue()
    total_rows = sum(counts.values())
    if total_rows == 0:
        raise RuntimeError(f"No Bronze rows found at {input_path}")
    rows_by_file: dict[str, int] = {}
    rejected_by_file: dict[str, int] = {}
    reasons: dict[str, int] = {}
    for (source_file, status), count in counts.items():
        rows_by_file[source_file] = rows_by_file.get(source_file, 0) + count
        if status != "clean":
            rejected_by_file[source_file] = rejected_by_file.get(source_file, 0) + count
            reasons[status] = reasons.get(status, 0) + count
    rejected_rows = sum(reasons.values())

    clean = spark.read.schema(CLEAN_SCHEMA).json(validated.filter(lambda item: item[1] == "clean").map(lambda item: item[2]))
    # A total order: highest counts first, then file name, then a hash of the
    # whole row, so every run keeps the same row.
    window = Window.partitionBy("video_id", "trending_date", "region").orderBy(
        *[F.col(column).desc_nulls_last() for column in DEDUPE_ORDER],
        F.col("source_file"),
        F.sha2(F.to_json(F.struct(*[F.col(column) for column in sorted(clean.columns)])), 256),
    )
    ranked = clean.withColumn("_rn", F.row_number().over(window)).persist(StorageLevel.MEMORY_AND_DISK)
    duplicate_rows = ranked.filter("_rn > 1").count()
    clean_rows = total_rows - rejected_rows - duplicate_rows
    duplicates = ranked.filter("_rn > 1").drop("_rn").withColumn("quarantine_reason", F.lit("DUPLICATE_ROW"))

    quarantine = []
    if rejected_rows:
        quarantine.append(_as_text(spark.read.json(
            validated.filter(lambda item: item[1] != "clean").map(lambda item: item[2]))))
    if duplicate_rows:
        quarantine.append(_as_text(duplicates))
    if quarantine:
        rows = quarantine[0] if len(quarantine) == 1 else quarantine[0].unionByName(quarantine[1], allowMissingColumns=True)
        rows.coalesce(1).write.mode("append").partitionBy("quarantine_reason").parquet(args["QUARANTINE_PATH"])

    threshold = float(args["MIN_DQ_PASS_RATE"])
    report = data_quality_report(total_rows=total_rows, clean_rows=clean_rows, rejected_rows=[],
                                 duplicate_rows=duplicate_rows, threshold=threshold)
    report["files"] = file_quality(rows_by_file, rejected_by_file, threshold)
    report["pass"] = bool(clean_rows and report["pass"] and all(item["pass"] for item in report["files"]))
    # Silver is written only when the gate will pass, so the rows of a blocked
    # file can never reach Gold on a later run.
    if report["pass"]:
        silver = ranked.filter("_rn = 1").drop("_rn").withColumn("category_name", category_name(_refresh_categories(args)))
        write_silver(spark, silver, args["SILVER_PATH"])
    report["silver_written"] = report["pass"]
    if duplicate_rows:
        reasons["DUPLICATE_ROW"] = duplicate_rows
    report.update({
        "reasons": reasons,
        "rejected_validation_rows": rejected_rows,
        "quarantined_total_rows": rejected_rows + duplicate_rows,
        "run_id": args["RUN_ID"],
        "input_path": input_path,
        "schema_drift": drift,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
    })
    key = args["DQ_REPORT_KEY"].strip()
    write_json(f"{root}/{key}" if key else f"{args['DQ_REPORT_PATH'].rstrip('/')}/{args['RUN_ID']}.json", report)
    print(json.dumps({"DQ_REPORT": report}, indent=2))
    ranked.unpersist()
    validated.unpersist()
    return report
