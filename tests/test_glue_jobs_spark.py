"""Run the two real Glue scripts on local Spark with small files.

AWS is replaced by stand-ins: S3 is a temp folder, Redshift is DuckDB and the
Iceberg write is skipped. Everything else is the script that Glue runs.
Skipped when pyspark or duckdb is not installed.
"""
import csv
import io
import json
import os
import runpy
import sys
import types
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
duckdb = pytest.importorskip("duckdb")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))
COLUMNS = ["video_id", "trending_date", "title", "channel_title", "category_id", "publish_time",
           "tags", "views", "likes", "dislikes", "comment_count", "description"]


@pytest.fixture(scope="session")
def spark():
    os.environ["PYTHONPATH"] = os.pathsep.join([str(SRC), os.environ.get("PYTHONPATH", "")])
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (SparkSession.builder.master("local[2]").appName("glue-jobs")
               .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


class FakeS3:
    """Paths look like /tmp/x, so the scripts see an empty bucket name."""

    def put_object(self, Bucket, Key, Body, **_):
        path = Path("/") / Key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(Body)

    def get_object(self, Bucket, Key):
        from botocore.exceptions import ClientError
        path = Path("/") / Key
        if not path.exists():
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(path.read_bytes())}


class Lake:
    def __init__(self, root, spark, monkeypatch):
        self.root, self.spark, self.monkeypatch = Path(root), spark, monkeypatch
        self.db = duckdb.connect()
        self.db.execute("""CREATE SCHEMA gold; CREATE TABLE gold.category_daily_summary (
            category_id INTEGER, category_name VARCHAR, trending_date DATE, region VARCHAR,
            video_count BIGINT, total_views BIGINT, total_likes BIGINT, total_dislikes BIGINT,
            total_comments BIGINT, avg_views_per_video DOUBLE, avg_engagement_ratio DOUBLE)""")
        self.fail_on = None  # SQL text at which the pretend Redshift breaks
        reference = self.root / "reference/categories/youtube_categories.json"
        reference.parent.mkdir(parents=True)
        reference.write_text(json.dumps([{"category_id": 22, "category_title": "People & Blogs"}]))

    def upload(self, name, rows):
        path = self.root / "bronze/youtube" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
        return f"bronze/youtube/{name}"

    def _sql(self, text):
        for statement in filter(None, (part.strip() for part in text.split(";"))):
            if self.fail_on and self.fail_on in statement:
                raise RuntimeError("connection lost")
            self.db.execute(statement)

    def _run(self, script, args):
        lake, spark = self, self.spark
        spark.conf.unset("spark.sql.sources.partitionOverwriteMode")

        class GlueContext:
            def __init__(self, _):
                self.spark_session = spark
                self.write_dynamic_frame = self

            def from_jdbc_conf(self, frame, catalog_connection, connection_options, redshift_tmp_dir):
                lake._sql(connection_options["preactions"])
                marks = ", ".join("?" * len(frame.columns))
                lake.db.executemany(f"INSERT INTO {connection_options['dbtable']} VALUES ({marks})",
                                    [list(row) for row in frame.collect()])
                try:
                    lake._sql(connection_options["postactions"])
                except RuntimeError:
                    try:
                        lake.db.execute("ROLLBACK")
                    except duckdb.Error:
                        pass
                    raise

        modules = {name: types.ModuleType(name) for name in
                   ("awsglue", "awsglue.context", "awsglue.job", "awsglue.utils", "awsglue.dynamicframe")}
        modules["awsglue.context"].GlueContext = GlueContext
        modules["awsglue.job"].Job = lambda _: types.SimpleNamespace(init=lambda *a: None, commit=lambda: None)
        modules["awsglue.utils"].getResolvedOptions = lambda argv, names: {name: args[name] for name in names}
        modules["awsglue.dynamicframe"].DynamicFrame = types.SimpleNamespace(fromDF=lambda df, *_: df)
        with self.monkeypatch.context() as patch:
            for name, module in modules.items():
                patch.setitem(sys.modules, name, module)
            import boto3
            patch.setattr(boto3, "client", lambda *a, **k: FakeS3())
            real_sql = SparkSession.sql
            patch.setattr(SparkSession, "sql", lambda s, q, *a, **k: None if "iceberg" in q else real_sql(s, q, *a, **k))
            patch.setattr(DataFrame, "writeTo", lambda *a: types.SimpleNamespace(overwritePartitions=lambda: None))
            runpy.run_path(str(SRC / "glue_jobs" / script), run_name="__main__")

    def bronze_to_silver(self, key, run_id="run"):
        report = self.root / f"dq/{run_id}.json"
        self._run("bronze_to_silver.py", {
            "JOB_NAME": "b2s", "BRONZE_PATH": f"{self.root}/", "SILVER_PATH": f"{self.root}/silver/",
            "QUARANTINE_PATH": f"{self.root}/quarantine/", "DQ_REPORT_PATH": f"{self.root}/dq/",
            "CATEGORY_REF_PATH": f"{self.root}/reference/categories/", "YOUTUBE_API_KEY_SECRET_NAME": "none",
            "MIN_DQ_PASS_RATE": "0.95", "BRONZE_FILE": key, "DQ_REPORT_KEY": str(report).lstrip("/"), "RUN_ID": run_id})
        return json.loads(report.read_text())

    def silver_to_gold(self, incremental=False):
        self._run("silver_to_gold.py", {
            "JOB_NAME": "s2g", "SILVER_PATH": f"{self.root}/silver/", "GOLD_PATH": f"{self.root}/gold/",
            "CATEGORY_REF_PATH": f"{self.root}/reference/categories/", "REDSHIFT_CONNECTION": "c",
            "REDSHIFT_TABLE": "gold.category_daily_summary", "REDSHIFT_STAGE_TABLE": "gold.category_daily_summary_stage",
            "REDSHIFT_TMP_DIR": "t", "RUN_ID": "run", "WATERMARK_PATH": f"{self.root}/control/gold_watermark.json",
            "INCREMENTAL_MODE": str(incremental).lower(), "GOLD_ICEBERG_PATH": "x"})

    def live(self):
        return {(region, str(day)): (count, views) for region, day, count, views in self.db.execute(
            "SELECT region, trending_date, video_count, total_views FROM gold.category_daily_summary").fetchall()}

    def gold_files(self):
        rows = self.spark.read.parquet(f"{self.root}/gold/").collect()
        return sorted((row.region, str(row.trending_date), row.video_count) for row in rows)


@pytest.fixture
def lake(tmp_path, spark, monkeypatch):
    return Lake(tmp_path, spark, monkeypatch)


def video(video_id, day="17.14.11", views=100, **extra):
    return {"video_id": video_id, "trending_date": day, "title": "t", "channel_title": "c", "category_id": 22,
            "publish_time": "2017-11-13T17:13:01.000Z", "tags": "x", "views": views, "likes": 5,
            "dislikes": 1, "comment_count": 2, "description": "d", **extra}


def test_blocked_file_never_reaches_silver_or_gold(lake):
    good = lake.upload("USvideos.csv", [video(f"u{i}") for i in range(10)])
    bad = lake.upload("INvideos.csv", [video(f"i{i}", views="broken" if i < 5 else 100) for i in range(10)])
    report = lake.bronze_to_silver(bad)
    assert report["pass"] is False and report["silver_written"] is False
    assert not (lake.root / "silver").exists()
    assert lake.bronze_to_silver(good)["pass"] is True
    lake.silver_to_gold()
    assert set(lake.live()) == {("US", "2017-11-14")}


def test_backstop_reads_only_bronze_and_judges_each_file(lake):
    lake.upload("USvideos.csv", [video(f"u{i}") for i in range(200)])
    lake.upload("INvideos.csv", [video(f"i{i}", views="broken" if i < 5 else 100) for i in range(10)])
    report = lake.bronze_to_silver("")
    assert report["total_bronze_rows"] == 210
    assert report["validity_rate"] > 0.95  # the bad file is hidden in the average
    assert {item["file"]: item["pass"] for item in report["files"]} == {"USvideos.csv": True, "INvideos.csv": False}
    assert report["pass"] is False


def test_duplicate_with_highest_counts_is_kept_in_any_order(lake):
    rows = [video("a", views=100), video("a", views=300, likes=9), video("a", views=200), video("b")]
    for run, ordered in enumerate((rows, rows[::-1])):
        key = lake.upload("INvideos.csv", ordered)
        assert lake.bronze_to_silver(key, f"r{run}")["duplicate_rows"] == 2
        kept = {row.video_id: row.views for row in lake.spark.read.parquet(f"{lake.root}/silver/").collect()}
        assert kept == {"a": 300, "b": 100}


def test_incremental_loads_second_region_with_the_same_dates(lake):
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video("u1")]))
    lake.silver_to_gold(incremental=True)
    lake.bronze_to_silver(lake.upload("INvideos.csv", [video("i1"), video("i2")]))
    lake.silver_to_gold(incremental=True)
    assert lake.live() == {("US", "2017-11-14"): (1, 100), ("IN", "2017-11-14"): (2, 200)}
    marks = json.loads((lake.root / "control/gold_watermark.json").read_text())
    assert marks == {"watermarks": {"US": "2017-11-14", "IN": "2017-11-14"}}
    lake.silver_to_gold(incremental=True)  # nothing new: must finish cleanly
    assert len(lake.live()) == 2


def test_incremental_retry_does_not_duplicate_gold_files(lake):
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video("u1"), video("u2", day="17.15.11")]))
    lake.fail_on = "MERGE"
    with pytest.raises(RuntimeError):
        lake.silver_to_gold(incremental=True)
    assert not (lake.root / "control/gold_watermark.json").exists()
    lake.fail_on = None
    lake.silver_to_gold(incremental=True)
    assert lake.gold_files() == [("US", "2017-11-14", 1), ("US", "2017-11-15", 1)]
    assert len(lake.live()) == 2


def test_failed_full_refresh_keeps_previous_live_rows(lake):
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video("u1")]))
    lake.silver_to_gold()
    before = lake.live()
    lake.bronze_to_silver(lake.upload("INvideos.csv", [video("i1")]))
    lake.fail_on = "INSERT INTO gold.category_daily_summary\n"
    with pytest.raises(RuntimeError):
        lake.silver_to_gold()
    assert lake.live() == before
    lake.fail_on = None
    lake.silver_to_gold()
    assert len(lake.live()) == 2
