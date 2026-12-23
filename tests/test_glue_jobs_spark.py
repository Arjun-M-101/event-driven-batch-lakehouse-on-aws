"""Run the real Glue code and the real load SQL with small files.

Iceberg is real (the same 1.10 release Glue 5.1 uses, in a local catalog), so
the partition overwrites and the SCD Type 2 MERGE really run. Only AWS is
replaced: S3 is a temp folder and Redshift is DuckDB. Skipped when pyspark or
duckdb is not installed. The Iceberg jar is downloaded on the first run.
"""
import csv
import io
import json
import os
import re
import runpy
import sys
import tempfile
import types
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
duckdb = pytest.importorskip("duckdb")

from pyspark import SparkConf
from pyspark.sql import SparkSession  # noqa: E402

SRC = Path(__file__).resolve().parents[1] / "src"
ROOT = SRC.parent
sys.path[:0] = [str(SRC), str(SRC / "glue_jobs")]
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.0"
ICEBERG_JAR = os.environ.get("ICEBERG_JAR")  # optional: a local jar when Maven is not reachable
ICEBERG = os.environ.get("ICEBERG_CLASS_PREFIX", "") + "org.apache.iceberg"
CATALOG = "spark.sql.catalog.glue_catalog"
COLUMNS = ["video_id", "trending_date", "title", "channel_title", "category_id", "publish_time",
           "tags", "views", "likes", "dislikes", "comment_count", "description"]


@pytest.fixture(scope="session")
def spark():
    os.environ["PYTHONPATH"] = os.pathsep.join([str(SRC), str(SRC / "glue_jobs"), os.environ.get("PYTHONPATH", "")])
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

    def get_paginator(self, _):
        return self

    def paginate(self, Bucket, Prefix):
        path = Path("/") / Prefix
        folder = path if path.is_dir() else path.parent
        files = [item for item in folder.rglob("*") if item.is_file() and str(item).startswith(str(path))]
        return [{"Contents": [{"Size": item.stat().st_size} for item in files]}]


class Lake:
    def __init__(self, root, spark, monkeypatch):
        self.root, self.spark, self.monkeypatch = Path(root), spark, monkeypatch
        self.db = duckdb.connect()
        self.db.execute("""CREATE SCHEMA gold; CREATE TABLE gold.category_daily_summary (
            category_id INTEGER, category_name VARCHAR, trending_date DATE, region VARCHAR,
            video_count BIGINT, total_views BIGINT, total_likes BIGINT, total_dislikes BIGINT,
            total_comments BIGINT, avg_views_per_video DOUBLE, avg_engagement_ratio DOUBLE);
            CREATE TABLE gold.category_daily_summary_stage AS FROM gold.category_daily_summary LIMIT 0""")
        self.fail_on = None  # start of the statement at which the pretend Redshift breaks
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

    def _args(self, key="", run_id="run", incremental=False):
        return {
            "JOB_NAME": "etl", "RUN_ID": run_id, "BRONZE_PATH": f"{self.root}/", "BRONZE_FILE": key,
            "SILVER_PATH": f"{self.root}/silver/", "QUARANTINE_PATH": f"{self.root}/quarantine/",
            "DQ_REPORT_PATH": f"{self.root}/dq/", "DQ_REPORT_KEY": f"dq/{run_id}.json",
            "CATEGORY_REF_PATH": f"{self.root}/reference/categories/", "YOUTUBE_API_KEY_SECRET_NAME": "none",
            "MIN_DQ_PASS_RATE": "0.95", "GOLD_PATH": f"{self.root}/gold/", "DIM_VIDEO_PATH": f"{self.root}/dim_video/",
            "GOLD_EXPORT_PATH": f"{self.root}/redshift-tmp/gold/",
            "WATERMARK_PATH": f"{self.root}/control/gold_watermark.json", "INCREMENTAL_MODE": str(incremental).lower(),
            "ONE_MACHINE_LIMIT_MB": "1000"}

    def _with_fake_s3(self, work):
        with self.monkeypatch.context() as patch:
            import boto3
            patch.setattr(boto3, "client", lambda *a, **k: FakeS3())
            return work()

    def bronze_to_silver(self, key, run_id="run"):
        import bronze_to_silver
        report = self._with_fake_s3(lambda: bronze_to_silver.run(self.spark, self._args(key, run_id)))
        assert json.loads((self.root / f"dq/{run_id}.json").read_text()) == json.loads(json.dumps(report))
        return report

    def silver_to_gold(self, incremental=False):
        import silver_to_gold
        self._with_fake_s3(lambda: silver_to_gold.run(self.spark, self._args(incremental=incremental)))
        self.load_redshift()

    def whole_job(self, key, run_id="run"):
        """The script Glue starts, with only the awsglue modules replaced."""
        args = self._args(key, run_id)
        modules = {name: types.ModuleType(name) for name in ("awsglue", "awsglue.context", "awsglue.job", "awsglue.utils")}
        modules["awsglue.context"].GlueContext = lambda _: types.SimpleNamespace(spark_session=self.spark)
        modules["awsglue.job"].Job = lambda _: types.SimpleNamespace(init=lambda *a: None, commit=lambda: None)
        modules["awsglue.utils"].getResolvedOptions = lambda argv, names: {name: args[name] for name in names}
        with self.monkeypatch.context() as patch:
            for name, module in modules.items():
                patch.setitem(sys.modules, name, module)
            self._with_fake_s3(lambda: runpy.run_path(str(SRC / "glue_jobs/lakehouse_etl.py"), run_name="__main__"))

    def load_redshift(self, run_id="run"):
        """redshift/load_gold.sql in one transaction, as the Redshift Data API runs it."""
        text = re.sub(r"(?m)^--.*$", "", (ROOT / "redshift/load_gold.sql").read_text())
        self.db.execute("BEGIN")
        try:
            for statement in filter(None, (part.strip() for part in text.split(";"))):
                if self.fail_on and statement.startswith(self.fail_on):
                    raise RuntimeError("connection lost")
                copy = re.fullmatch(r"COPY (\S+) FROM 's3://BUCKET/(\S+)' IAM_ROLE 'LOAD_ROLE' FORMAT AS PARQUET", statement)
                if copy:
                    files = f"{self.root}/{copy[2].replace('RUN_ID', run_id)}*.parquet"
                    statement = f"INSERT INTO {copy[1]} SELECT * FROM read_parquet('{files}')"
                self.db.execute(statement)
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK")
            raise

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
    lake.fail_on = "COPY"
    with pytest.raises(RuntimeError):
        lake.silver_to_gold(incremental=True)
    lake.fail_on = None
    lake.silver_to_gold(incremental=True)  # Gold is complete already; Redshift still gets all of it
    assert lake.gold_lake_rows() == [("US", "2017-11-14", 1), ("US", "2017-11-15", 1)]
    assert len(lake.live()) == 2


def test_incremental_day_updates_gold_and_keeps_older_days(lake):
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video("u1")]))
    lake.silver_to_gold(incremental=True)
    lake.bronze_to_silver(lake.upload("USvideos_day2.csv", [video("u1", day="17.15.11"), video("u2", day="17.15.11")]))
    lake.silver_to_gold(incremental=True)
    assert lake.live() == {("US", "2017-11-14"): (1, 100), ("US", "2017-11-15"): (2, 200)}


def test_failed_full_refresh_keeps_previous_live_rows(lake):
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video("u1")]))
    lake.silver_to_gold()
    before = lake.live()
    lake.bronze_to_silver(lake.upload("INvideos.csv", [video("i1")]))
    lake.fail_on = "INSERT INTO gold.category_daily_summary "  # the live table is already empty here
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


def test_silver_keeps_the_other_days_of_the_month_and_makes_few_files(lake):
    days = [f"17.{day:02d}.11" for day in range(1, 29)] + ["17.05.12"]
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video(f"u{day}", day=day) for day in days]))
    lake.bronze_to_silver(lake.upload("USvideos_fix.csv", [video("fixed", day="17.10.11", views=7)]))
    rows = {str(row.trending_date): row.video_id for row in lake.table("silver_videos").collect()}
    assert len(rows) == 29 and rows["2017-11-10"] == "fixed" and rows["2017-11-11"] == "u17.11.11"
    assert rows["2017-12-05"] == "u17.05.12"
    assert lake.table("silver_videos.files").count() == 2  # one per month, not one per day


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


def test_the_glue_script_runs_both_halves_and_stops_at_the_gate(lake):
    lake.whole_job(lake.upload("USvideos.csv", [video("u1"), video("u1", views=5), video("#NAME?")] + [
        video(f"v{n}") for n in range(40)]), "good")
    lake.load_redshift("good")
    assert lake.live() == {("US", "2017-11-14"): (41, 4100)}
    quarantined = {row.quarantine_reason: row["count"] for row in
                   lake.spark.read.parquet(f"{lake.root}/quarantine").groupBy("quarantine_reason").count().collect()}
    assert quarantined == {"DUPLICATE_ROW": 1, "INVALID_VIDEO_ID": 1}
    lake.whole_job(lake.upload("INvideos.csv", [video(f"i{n}", views="broken") for n in range(5)]), "blocked")
    assert json.loads((lake.root / "dq/blocked.json").read_text())["pass"] is False
    assert not (lake.root / "redshift-tmp/gold/blocked").exists()  # nothing for Redshift to load
    assert lake.table("silver_videos").where("region = 'IN'").count() == 0


@pytest.mark.parametrize("limit, expected", [("1000", True), ("0", False)])
def test_only_a_small_run_stays_on_one_machine(tmp_path, spark, monkeypatch, limit, expected):
    import s3_files
    lake = Lake(tmp_path, spark, monkeypatch)
    args = {**lake._args(lake.upload("USvideos.csv", [])), "ONE_MACHINE_LIMIT_MB": limit}
    assert lake._with_fake_s3(lambda: s3_files.fits_one_machine(args)) is expected


def test_a_run_without_executors_does_not_use_the_glue_committer(lake):
    """Glue's magicv2 committer leaves no file behind when Spark runs on the driver alone."""
    seen = {}
    real = SparkConf.set
    lake.monkeypatch.setattr(SparkConf, "set", lambda self, key, value: (seen.update({key: value}), real(self, key, value))[1])
    lake.whole_job(lake.upload("USvideos.csv", [video("u1")]))
    assert seen["spark.master"] == "local[*]"
    assert seen["spark.hadoop.fs.s3a.committer.name"] == "file"


def test_a_missing_export_stops_the_job(lake):
    """Spark said the write worked, but there is no file: fail here, not in Redshift."""
    import silver_to_gold
    lake.bronze_to_silver(lake.upload("USvideos.csv", [video("u1")]))
    lake.monkeypatch.setattr(silver_to_gold, "total_mb", lambda uri: 0)
    with pytest.raises(RuntimeError, match="Gold file for Redshift is missing"):
        lake.silver_to_gold()


def test_the_daily_run_reads_every_file(lake):
    lake.upload("USvideos.csv", [video("u1")])
    lake.upload("INvideos.csv", [video("i1")])
    lake.whole_job("all")
    assert {row[0] for row in lake.gold_lake_rows()} == {"IN", "US"}


def test_no_glue_argument_is_empty():
    """Glue drops an empty value and the job then stops with an argument error."""
    assert not re.findall(r'"--\w+"\s*=\s*""', (ROOT / "terraform/glue.tf").read_text())
    assert 'triggeredKey = "all"' in (ROOT / "terraform/eventbridge.tf").read_text()
