"""Run the two real Glue scripts on local Spark with small files.

Iceberg is real (the same 1.10 release Glue 5.1 uses, in a local catalog), so
the partition overwrites and the SCD Type 2 MERGE really run. Only AWS is
replaced: S3 is a temp folder and Redshift is DuckDB. Skipped when pyspark or
duckdb is not installed. The Iceberg jar is downloaded on the first run.
"""
import csv
import io
import json
import os
import runpy
import sys
import tempfile
import types
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
duckdb = pytest.importorskip("duckdb")

from pyspark.sql import SparkSession  # noqa: E402

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.0"
ICEBERG_JAR = os.environ.get("ICEBERG_JAR")  # optional: a local jar when Maven is not reachable
ICEBERG = os.environ.get("ICEBERG_CLASS_PREFIX", "") + "org.apache.iceberg"
CATALOG = "spark.sql.catalog.glue_catalog"
COLUMNS = ["video_id", "trending_date", "title", "channel_title", "category_id", "publish_time",
           "tags", "views", "likes", "dislikes", "comment_count", "description"]


@pytest.fixture(scope="session")
def spark():
    os.environ["PYTHONPATH"] = os.pathsep.join([str(SRC), os.environ.get("PYTHONPATH", "")])
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (SparkSession.builder.master("local[2]").appName("glue-jobs")
               .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.jars" if ICEBERG_JAR else "spark.jars.packages", ICEBERG_JAR or ICEBERG_PACKAGE)
               .config("spark.sql.extensions", f"{ICEBERG}.spark.extensions.IcebergSparkSessionExtensions")
               .config(CATALOG, f"{ICEBERG}.spark.SparkCatalog")
               .config(f"{CATALOG}.catalog-impl", f"{ICEBERG}.inmemory.InMemoryCatalog")
               .config(f"{CATALOG}.io-impl", f"{ICEBERG}.hadoop.HadoopFileIO")
               .config(f"{CATALOG}.warehouse", tempfile.mkdtemp())
               .config(f"{CATALOG}.cache-enabled", "false").getOrCreate())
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
        spark.sql("CREATE NAMESPACE IF NOT EXISTS glue_catalog.youtube_lakehouse")
        for table in ("silver_videos", "gold_category_daily_summary", "gold_dim_video"):
            spark.sql(f"DROP TABLE IF EXISTS glue_catalog.youtube_lakehouse.{table}")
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
            "JOB_NAME": "s2g", "GOLD_PATH": f"{self.root}/gold/", "DIM_VIDEO_PATH": f"{self.root}/dim_video/",
            "CATEGORY_REF_PATH": f"{self.root}/reference/categories/", "REDSHIFT_CONNECTION": "c",
            "REDSHIFT_TABLE": "gold.category_daily_summary", "REDSHIFT_STAGE_TABLE": "gold.category_daily_summary_stage",
            "REDSHIFT_TMP_DIR": "t", "RUN_ID": "run", "WATERMARK_PATH": f"{self.root}/control/gold_watermark.json",
            "INCREMENTAL_MODE": str(incremental).lower()})

    def live(self):
        return {(region, str(day)): (count, views) for region, day, count, views in self.db.execute(
            "SELECT region, trending_date, video_count, total_views FROM gold.category_daily_summary").fetchall()}

    def table(self, name):
        return self.spark.table(f"glue_catalog.youtube_lakehouse.{name}")

    def gold_lake_rows(self):
        return sorted((row.region, str(row.trending_date), row.video_count)
                      for row in self.table("gold_category_daily_summary").collect())

    def history(self, video_id):
        rows = self.table("gold_dim_video").where(f"video_id = '{video_id}'").orderBy("region", "version").collect()
        return [(row.region, row.version, row.title, str(row.effective_from),
                 str(row.effective_to) if row.effective_to else None, row.is_current) for row in rows]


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
        kept = {row.video_id: row.views for row in lake.table("silver_videos").collect()}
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


def test_incremental_retry_does_not_duplicate_gold_rows(lake):
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video("u1"), video("u2", day="17.15.11")]))
    lake.fail_on = "MERGE"
    with pytest.raises(RuntimeError):
        lake.silver_to_gold(incremental=True)
    assert not (lake.root / "control/gold_watermark.json").exists()
    lake.fail_on = None
    lake.silver_to_gold(incremental=True)
    assert lake.gold_lake_rows() == [("US", "2017-11-14", 1), ("US", "2017-11-15", 1)]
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


def test_silver_reload_replaces_only_that_files_partitions_in_one_commit(lake):
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video("u1"), video("u2")]))
    lake.bronze_to_silver(lake.upload("INvideos.csv", [video("i1")]))
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video("u1", views=500)]))
    rows = {(row.region, row.video_id): row.views for row in lake.table("silver_videos").collect()}
    assert rows == {("US", "u1"): 500, ("IN", "i1"): 100}
    snapshots = lake.table("silver_videos.snapshots").count()
    assert snapshots == 3  # one commit per file, so a reader never sees a half-loaded region


def test_scd2_title_change_closes_old_version_and_opens_new(lake):
    lake.bronze_to_silver(lake.upload("USvideos.csv", [
        video("v", day="17.14.11", title="old"), video("v", day="17.15.11", title="old"),
        video("v", day="17.20.11", title="new"), video("same", day="17.14.11"), video("same", day="17.20.11")]))
    lake.silver_to_gold()
    assert lake.history("v") == [("US", 1, "old", "2017-11-14", "2017-11-19", False),
                                 ("US", 2, "new", "2017-11-20", None, True)]
    assert lake.history("same") == [("US", 1, "t", "2017-11-14", None, True)]


def test_scd2_change_arriving_in_a_later_file_updates_the_existing_row(lake):
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video("v", title="old")]))
    lake.silver_to_gold(incremental=True)
    first_key = lake.table("gold_dim_video").collect()[0].video_key
    lake.bronze_to_silver(lake.upload("USvideos_day2.csv", [video("v", day="17.15.11", title="new")]))
    lake.silver_to_gold(incremental=True)
    assert lake.history("v") == [("US", 1, "old", "2017-11-14", "2017-11-14", False),
                                 ("US", 2, "new", "2017-11-15", None, True)]
    assert first_key in {row.video_key for row in lake.table("gold_dim_video").collect()}


def test_scd2_rerun_adds_nothing_and_a_corrected_file_removes_the_false_version(lake):
    days = [video("v", day="17.14.11", title="a"), video("v", day="17.15.11", title="wrong"),
            video("v", day="17.16.11", title="a")]
    lake.bronze_to_silver(lake.upload("USvideos.csv", days))
    lake.silver_to_gold()
    assert [row[1:3] for row in lake.history("v")] == [(1, "a"), (2, "wrong"), (3, "a")]  # a title can come back
    lake.silver_to_gold()
    assert len(lake.history("v")) == 3
    days[1]["title"] = "a"
    lake.bronze_to_silver(lake.upload("USvideos.csv", days))
    lake.silver_to_gold()
    assert lake.history("v") == [("US", 1, "a", "2017-11-14", None, True)]


def test_scd2_point_in_time_join_finds_the_title_shown_that_day(lake):
    lake.bronze_to_silver(lake.upload("USvideos.csv", [
        video("v", day="17.14.11", title="old"), video("v", day="17.15.11", title="new")]))
    lake.silver_to_gold()
    rows = lake.spark.sql("""
        SELECT CAST(s.trending_date AS STRING) AS day, d.title
        FROM glue_catalog.youtube_lakehouse.silver_videos s
        JOIN glue_catalog.youtube_lakehouse.gold_dim_video d
          ON s.region = d.region AND s.video_id = d.video_id
         AND s.trending_date BETWEEN d.effective_from AND COALESCE(d.effective_to, DATE '9999-12-31')
        ORDER BY day""").collect()
    assert [(row.day, row.title) for row in rows] == [("2017-11-14", "old"), ("2017-11-15", "new")]


def test_live_check_files_give_what_the_live_check_expects(lake):
    sys.path.insert(0, str(SRC.parent / "scripts"))
    from e2e_check import make_csv

    def upload(name, region, **options):
        path = lake.root / "bronze/youtube" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(make_csv(region, **options))
        return f"bronze/youtube/{name}"

    assert lake.bronze_to_silver(upload("JPvideos_live_check.csv", "JP"), "jp")["pass"]
    lake.silver_to_gold()
    assert [row[1:] for row in lake.history("checkJP0000")] == [
        (1, "Old title", "2017-11-14", "2017-11-14", False), (2, "New title", "2017-11-15", None, True)]
    report = lake.bronze_to_silver(upload("MXvideos_live_check.csv", "MX", bad=True), "mx")
    assert report["pass"] is False and report["silver_written"] is False
    assert lake.bronze_to_silver(upload("KRvideos_live_check.csv", "KR"), "kr")["pass"]
    lake.silver_to_gold()
    totals = lake.db.execute("SELECT region, COUNT(*), SUM(video_count) FROM gold.category_daily_summary "
                             "GROUP BY region ORDER BY region").fetchall()
    assert totals == [("JP", 4, 20), ("KR", 4, 20)]
