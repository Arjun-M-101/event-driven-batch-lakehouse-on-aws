resource "aws_athena_workgroup" "detail_queries" {
  name          = "${var.project_name}-detail"
  force_destroy = true # a used workgroup keeps its query history, and without this destroy stops here

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lakehouse.id}/athena-results/"
    }
  }
}

resource "aws_athena_named_query" "video_detail" {
  name        = "${var.project_name}-video-detail"
  workgroup   = aws_athena_workgroup.detail_queries.name
  database    = aws_glue_catalog_database.lakehouse.name
  description = "Per-video Silver detail for drill-down and ad-hoc investigation"
  query       = <<-SQL
    SELECT
      video_id,
      title,
      channel_title,
      category_id,
      region,
      trending_date,
      views,
      likes,
      dislikes,
      comment_count,
      engagement_ratio
    FROM silver_videos
    ORDER BY views DESC
    LIMIT 500;
  SQL
}

resource "aws_athena_named_query" "likes_vs_comments" {
  name        = "${var.project_name}-likes-vs-comments"
  workgroup   = aws_athena_workgroup.detail_queries.name
  database    = aws_glue_catalog_database.lakehouse.name
  description = "Per-video likes vs comments detail query"
  query       = <<-SQL
    SELECT title, region, likes, comment_count, views
    FROM silver_videos
    WHERE views >= 100000
    ORDER BY likes DESC
    LIMIT 5000;
  SQL
}

resource "aws_athena_named_query" "title_history" {
  name        = "${var.project_name}-title-history"
  workgroup   = aws_athena_workgroup.detail_queries.name
  database    = aws_glue_catalog_database.lakehouse.name
  description = "SCD Type 2: every version of the videos whose title, channel or category changed"
  query       = <<-SQL
    WITH changed AS (SELECT DISTINCT region, video_id FROM gold_dim_video WHERE version > 1)
    SELECT v.region, v.video_id, v.version, v.title, v.channel_title, v.category_id,
           v.effective_from, v.effective_to, v.is_current
    FROM gold_dim_video v
    JOIN changed c ON c.region = v.region AND c.video_id = v.video_id
    ORDER BY v.region DESC, v.video_id, v.version
    LIMIT 200;
  SQL
}

resource "aws_athena_named_query" "title_on_that_day" {
  name        = "${var.project_name}-title-on-that-day"
  workgroup   = aws_athena_workgroup.detail_queries.name
  database    = aws_glue_catalog_database.lakehouse.name
  description = "Views earned by each title of a renamed video (point-in-time join to the SCD Type 2 table)"
  query       = <<-SQL
    WITH changed AS (SELECT DISTINCT region, video_id FROM gold_dim_video WHERE version > 1)
    SELECT d.region, d.video_id, d.version, d.title, COUNT(*) AS trending_days, MAX(s.views) AS highest_views
    FROM silver_videos s
    JOIN gold_dim_video d
      ON s.region = d.region
     AND s.video_id = d.video_id
     AND s.trending_date BETWEEN d.effective_from AND COALESCE(d.effective_to, DATE '9999-12-31')
    JOIN changed c ON c.region = d.region AND c.video_id = d.video_id
    GROUP BY d.region, d.video_id, d.version, d.title
    ORDER BY d.region DESC, d.video_id, d.version
    LIMIT 200;
  SQL
}

resource "aws_athena_named_query" "table_snapshots" {
  name        = "${var.project_name}-table-snapshots"
  workgroup   = aws_athena_workgroup.detail_queries.name
  database    = aws_glue_catalog_database.lakehouse.name
  description = "Iceberg commits of the Silver table. Use a snapshot_id with FOR VERSION AS OF to read an earlier state"
  query       = <<-SQL
    SELECT committed_at, snapshot_id, operation, summary['added-records'] AS added_records, summary['total-records'] AS total_records
    FROM "silver_videos$snapshots"
    ORDER BY committed_at DESC;
  SQL
}
