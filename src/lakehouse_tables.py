"""Iceberg tables of the lakehouse, and the SCD Type 2 history of each video.

Every table is Apache Iceberg in the Glue Data Catalog, so each write is one
atomic commit and Athena can read any earlier snapshot.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pyspark.sql.functions import broadcast, expr

DATABASE = "glue_catalog.youtube_lakehouse"
SILVER_TABLE = f"{DATABASE}.silver_videos"
GOLD_TABLE = f"{DATABASE}.gold_category_daily_summary"
DIM_VIDEO_TABLE = f"{DATABASE}.gold_dim_video"

SILVER_COLUMNS = {
    "video_id": "STRING", "trending_date": "DATE", "region": "STRING", "title": "STRING",
    "channel_title": "STRING", "category_id": "INT", "category_name": "STRING", "publish_time": "STRING",
    "views": "BIGINT", "likes": "BIGINT", "dislikes": "BIGINT", "comment_count": "BIGINT",
    "engagement_ratio": "DOUBLE", "comments_disabled": "BOOLEAN", "ratings_disabled": "BOOLEAN",
    "video_error_or_removed": "BOOLEAN", "source_file": "STRING",
}
GOLD_COLUMNS = {
    "category_id": "INT", "category_name": "STRING", "trending_date": "DATE", "region": "STRING",
    "video_count": "BIGINT", "total_views": "BIGINT", "total_likes": "BIGINT", "total_dislikes": "BIGINT",
    "total_comments": "BIGINT", "avg_views_per_video": "DOUBLE", "avg_engagement_ratio": "DOUBLE",
}
DIM_VIDEO_COLUMNS = {
    "video_key": "STRING", "region": "STRING", "video_id": "STRING", "version": "INT", "title": "STRING",
    "channel_title": "STRING", "category_id": "INT", "effective_from": "DATE", "effective_to": "DATE",
    "is_current": "BOOLEAN", "last_seen": "DATE",
}


def create_table_sql(table: str, columns: dict[str, str], partitions: tuple[str, ...], location: str) -> str:
    # Fanout off: Spark sorts by partition and keeps one Parquet file open per
    # task, so a file with many months cannot run a small worker out of memory.
    body = ", ".join(f"{name} {kind}" for name, kind in columns.items())
    return (f"CREATE TABLE IF NOT EXISTS {table} ({body}) USING iceberg "
            f"PARTITIONED BY ({', '.join(partitions)}) LOCATION '{location.rstrip('/')}' "
            "TBLPROPERTIES ('format-version'='2', 'write.spark.fanout.enabled'='false')")


def conform(frame, columns: dict[str, str]):
    """Same columns, order and types as the table, whatever Spark inferred."""
    return frame.selectExpr(*[f"CAST({name} AS {kind}) AS {name}" for name, kind in columns.items()])


def write_silver(spark, rows, location: str) -> None:
    """Replace the region/day combinations of this load, in one atomic commit.

    One partition per region and month. With one per day, 410 days became 410
    files of about 20 KB, and opening them cost more than reading them. Iceberg
    replaces whole partitions, so days of the same month that are not in this
    load are read back and written again with it."""
    spark.sql(create_table_sql(SILVER_TABLE, SILVER_COLUMNS, ("region", "months(trending_date)"), location))
    rows = conform(rows, SILVER_COLUMNS).persist()
    loaded = rows.select("region", "trending_date").distinct().persist()
    months = loaded.selectExpr("region", "date_trunc('MONTH', trending_date) AS month").distinct()
    kept = (spark.table(SILVER_TABLE)
            .join(broadcast(loaded), ["region", "trending_date"], "left_anti")
            .withColumn("month", expr("date_trunc('MONTH', trending_date)"))
            .join(broadcast(months), ["region", "month"], "left_semi"))
    conform(rows.unionByName(kept.drop("month")), SILVER_COLUMNS).writeTo(SILVER_TABLE).overwritePartitions()
    loaded.unpersist()
    rows.unpersist()


def write_gold(spark, rows, location: str, incremental: bool) -> None:
    """Gold is one small row per category, day and region, so one partition per region is enough."""
    spark.sql(create_table_sql(GOLD_TABLE, GOLD_COLUMNS, ("region",), location))
    if not incremental:
        rows.writeTo(GOLD_TABLE).overwrite(expr("true"))
        return
    rows.createOrReplaceTempView("gold_updates")
    spark.sql(f"""
        MERGE INTO {GOLD_TABLE} AS t USING gold_updates AS s
        ON t.category_id = s.category_id AND t.trending_date = s.trending_date AND t.region = s.region
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


# A new version starts on the first day a title, channel or category differs
# from the day before it in the data. The old version ends the day before that.
# video_key is the surrogate key: it stays the same on every rebuild.
VIDEO_HISTORY_SQL = """
WITH days AS (
    SELECT region, video_id, trending_date, title, channel_title, category_id,
           LAG(STRUCT(title, channel_title, category_id)) OVER w AS previous,
           ROW_NUMBER() OVER w AS day_number
    FROM {silver}
    WINDOW w AS (PARTITION BY region, video_id ORDER BY trending_date)
),
versions AS (
    SELECT *, CAST(SUM(CASE WHEN day_number = 1 OR NOT (previous <=> STRUCT(title, channel_title, category_id))
                       THEN 1 ELSE 0 END)
                   OVER (PARTITION BY region, video_id ORDER BY trending_date) AS INT) AS version
    FROM days
),
spans AS (
    SELECT region, video_id, version, FIRST(title) AS title, FIRST(channel_title) AS channel_title,
           FIRST(category_id) AS category_id, MIN(trending_date) AS effective_from, MAX(trending_date) AS last_seen
    FROM versions
    GROUP BY region, video_id, version
)
SELECT SHA2(CONCAT_WS('|', region, video_id, CAST(effective_from AS STRING)), 256) AS video_key,
       region, video_id, version, title, channel_title, category_id, effective_from,
       DATE_SUB(LEAD(effective_from) OVER v, 1) AS effective_to,
       LEAD(effective_from) OVER v IS NULL AS is_current,
       last_seen
FROM spans
WINDOW v AS (PARTITION BY region, video_id ORDER BY version)
"""

# One statement does the whole Type 2 change: it closes the old version, adds the
# new one, and removes a version that a corrected file has made untrue. Running it
# twice changes nothing.
MERGE_VIDEO_HISTORY_SQL = """
MERGE INTO {target} AS t
USING video_history_updates AS s
ON t.region = s.region AND t.video_key = s.video_key
WHEN MATCHED AND NOT (
    STRUCT(t.version, t.title, t.channel_title, t.category_id, t.effective_to, t.is_current, t.last_seen)
    <=> STRUCT(s.version, s.title, s.channel_title, s.category_id, s.effective_to, s.is_current, s.last_seen)
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE
"""

HISTORY_PROBLEMS_SQL = """
SELECT COUNT(*) AS problems FROM (
    SELECT region, video_id
    FROM video_history_updates
    GROUP BY region, video_id
    HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
    UNION ALL
    SELECT region, video_id FROM (
        SELECT region, video_id, effective_from, LAG(effective_to) OVER (
                   PARTITION BY region, video_id ORDER BY effective_from) AS previous_end
        FROM video_history_updates)
    WHERE previous_end >= effective_from
)
"""


def refresh_video_history(spark, location: str) -> None:
    """Rebuild the versions from Silver, check them, then MERGE the differences."""
    spark.sql(create_table_sql(DIM_VIDEO_TABLE, DIM_VIDEO_COLUMNS, ("region",), location))
    history = conform(spark.sql(VIDEO_HISTORY_SQL.format(silver=SILVER_TABLE)), DIM_VIDEO_COLUMNS).persist()
    history.createOrReplaceTempView("video_history_updates")
    problems = spark.sql(HISTORY_PROBLEMS_SQL).collect()[0]["problems"]
    if problems:
        raise RuntimeError(f"SCD Type 2 check failed for {problems} videos; dim_video was not changed")
    spark.sql(MERGE_VIDEO_HISTORY_SQL.format(target=DIM_VIDEO_TABLE))
    counts = spark.sql("SELECT COUNT(*) AS versions, SUM(CASE WHEN version > 1 THEN 1 ELSE 0 END) AS changes "
                       "FROM video_history_updates").collect()[0]
    print(f"dim_video (SCD Type 2): {counts['versions']} versions, {counts['changes']} attribute changes")
    history.unpersist()


def expire_old_snapshots(spark, days: int = 7, keep: int = 5) -> None:
    """Every load leaves an Iceberg snapshot. Drop the old ones so storage stays flat."""
    for table in (SILVER_TABLE, GOLD_TABLE, DIM_VIDEO_TABLE):
        try:
            spark.sql(f"CALL glue_catalog.system.expire_snapshots(table => '{table.split('.', 1)[1]}', "
                      f"older_than => TIMESTAMP '{(datetime.now(timezone.utc) - timedelta(days=days)):%Y-%m-%d %H:%M:%S}', "
                      f"retain_last => {keep})")
        except Exception as error:  # housekeeping must never fail a finished load
            print(f"WARNING: snapshots of {table} were not expired: {error}")
