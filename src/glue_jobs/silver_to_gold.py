"""Silver -> Gold: the daily summary, the video history, and one file for Redshift.

Glue does not talk to Redshift. It leaves the finished Gold table as one Parquet
file, and Step Functions tells Redshift to COPY it. So the job needs no VPC, no
JDBC driver and no database password.
"""
from __future__ import annotations

from pyspark.sql import functions as F

from lakehouse_tables import (
    GOLD_COLUMNS,
    GOLD_TABLE,
    SILVER_TABLE,
    conform,
    expire_old_snapshots,
    refresh_video_history,
    write_gold,
)
from s3_files import category_name, read_categories, read_json, total_mb, write_json
from transform_logic import advance_watermarks, parse_watermarks


def summarise(silver, lookup: dict[int, str]):
    """One row per category, day and region."""
    # The name is added after the aggregation: it is neither a grouping key nor a measure.
    return (
        silver.groupBy("category_id", "trending_date", "region")
        .agg(
            F.count(F.lit(1)).cast("long").alias("video_count"),
            F.sum("views").cast("long").alias("total_views"),
            F.sum("likes").cast("long").alias("total_likes"),
            F.sum(F.coalesce(F.col("dislikes"), F.lit(0))).cast("long").alias("total_dislikes"),
            F.sum("comment_count").cast("long").alias("total_comments"),
            F.round(F.avg("views"), 2).alias("avg_views_per_video"),
            F.round(F.avg("engagement_ratio"), 6).alias("avg_engagement_ratio"),
        )
        .withColumn("category_name", category_name(lookup))
    )


def _new_rows_only(silver, watermarks: dict[str, str]):
    # One watermark per region: loading US must not hide the same dates for IN.
    already_loaded = F.lit(False)
    for region, last_date in watermarks.items():
        already_loaded = already_loaded | (
            (F.col("region") == region) & (F.col("trending_date") <= F.lit(last_date).cast("date")))
    return silver.filter(~already_loaded)


def run(spark, args: dict) -> None:
    incremental = args["INCREMENTAL_MODE"].strip().lower() == "true"
    silver = spark.table(SILVER_TABLE)
    watermarks: dict[str, str] = {}
    if incremental:
        watermarks = parse_watermarks(read_json(args["WATERMARK_PATH"]))
        print(f"INCREMENTAL_MODE: watermarks per region: {watermarks or 'none, processing full history once'}")
        silver = _new_rows_only(silver, watermarks)

    gold = conform(summarise(silver, read_categories(args)), GOLD_COLUMNS).persist()
    rows = gold.count()
    print(f"Gold rows this run: {rows} (incremental_mode={incremental})")
    if rows or not incremental:
        write_gold(spark, gold, args["GOLD_PATH"], incremental)
        refresh_video_history(spark, args["DIM_VIDEO_PATH"])

    # Redshift always gets the whole Gold table. It is small, and a complete swap
    # is simpler and safer than a second MERGE in another system.
    full = spark.table(GOLD_TABLE) if incremental else gold
    export = f"{args['GOLD_EXPORT_PATH'].rstrip('/')}/{args['RUN_ID']}/"
    conform(full, GOLD_COLUMNS).coalesce(1).write.mode("overwrite") \
        .option("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false") \
        .parquet(export)
    # Spark can report success although nothing arrived in S3. COPY reads the same prefix.
    if not total_mb(f"{export}part-"):
        raise RuntimeError(f"The Gold file for Redshift is missing in {export}")

    if incremental and rows:
        loaded = {row["region"]: str(row["last_date"]) for row in
                  gold.groupBy("region").agg(F.max("trending_date").alias("last_date")).collect()}
        watermarks = advance_watermarks(watermarks, loaded)
        write_json(args["WATERMARK_PATH"], {"watermarks": watermarks})
        print(f"INCREMENTAL_MODE: watermarks advanced to {watermarks}")
    gold.unpersist()
    # Housekeeping belongs to the daily run. Nobody should wait for it after an upload.
    if not args["BRONZE_FILE"].strip():
        expire_old_snapshots(spark)
