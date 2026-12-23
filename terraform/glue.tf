locals {
  glue_script = "glue_jobs/lakehouse_etl.py"
  glue_modules = [
    "transform_logic.py", "category_enrichment.py", "api_client.py", "s3_files.py", "lakehouse_tables.py",
    "glue_jobs/bronze_to_silver.py", "glue_jobs/silver_to_gold.py",
  ]

  # The job writes Apache Iceberg tables through the Glue Data Catalog.
  iceberg_conf = join(" --conf ", [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.glue_catalog.warehouse=s3://${aws_s3_bucket.lakehouse.bucket}/",
  ])
}

resource "aws_glue_catalog_database" "lakehouse" {
  name        = "youtube_lakehouse"
  description = "AWS Glue Data Catalog database for the YouTube medallion lakehouse"
}

resource "aws_s3_object" "glue_code" {
  for_each     = toset(concat([local.glue_script], local.glue_modules))
  bucket       = aws_s3_bucket.lakehouse.id
  key          = "glue-scripts/${basename(each.value)}"
  source       = "${path.module}/../src/${each.value}"
  etag         = filemd5("${path.module}/../src/${each.value}")
  content_type = "text/x-python"
}

resource "aws_s3_object" "category_reference_seed" {
  bucket       = aws_s3_bucket.lakehouse.id
  key          = "reference/categories/youtube_categories.json"
  source       = "${path.module}/../reference/youtube_categories.json"
  etag         = filemd5("${path.module}/../reference/youtube_categories.json")
  content_type = "application/json"
}

# One job from Bronze to Gold. Starting Glue takes longer than processing a file,
# so the pipeline starts it once. It needs no VPC: it reads and writes only S3
# and the Glue Data Catalog, and Redshift fetches the Gold file by itself.
resource "aws_glue_job" "etl" {
  name         = "${var.project_name}-etl"
  role_arn     = aws_iam_role.glue_job_role.arn
  glue_version = "5.1"
  worker_type  = "G.1X"

  number_of_workers = var.glue_worker_count
  timeout           = 30
  max_retries       = 0 # Step Functions retries once; two retry layers would multiply the cost

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lakehouse.bucket}/${aws_s3_object.glue_code[local.glue_script].key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--extra-py-files"                   = join(",", [for file in local.glue_modules : "s3://${aws_s3_bucket.lakehouse.bucket}/${aws_s3_object.glue_code[file].key}"])
    "--RUN_ID"                           = "manual"
    "--BRONZE_PATH"                      = "s3://${aws_s3_bucket.lakehouse.bucket}/"
    "--BRONZE_FILE"                      = "all"
    "--SILVER_PATH"                      = "s3://${aws_s3_bucket.lakehouse.bucket}/silver/videos/"
    "--QUARANTINE_PATH"                  = "s3://${aws_s3_bucket.lakehouse.bucket}/quarantine/youtube/"
    "--DQ_REPORT_PATH"                   = "s3://${aws_s3_bucket.lakehouse.bucket}/dq-reports/bronze-to-silver/"
    "--DQ_REPORT_KEY"                    = "dq-reports/bronze-to-silver/manual.json"
    "--CATEGORY_REF_PATH"                = "s3://${aws_s3_bucket.lakehouse.bucket}/reference/categories/"
    "--YOUTUBE_API_KEY_SECRET_NAME"      = aws_secretsmanager_secret.youtube_api_key.name
    "--MIN_DQ_PASS_RATE"                 = tostring(var.min_dq_pass_rate)
    "--GOLD_PATH"                        = "s3://${aws_s3_bucket.lakehouse.bucket}/gold/category_daily_summary/"
    "--DIM_VIDEO_PATH"                   = "s3://${aws_s3_bucket.lakehouse.bucket}/gold/dim_video/"
    "--GOLD_EXPORT_PATH"                 = "s3://${aws_s3_bucket.lakehouse.bucket}/redshift-tmp/gold/"
    "--WATERMARK_PATH"                   = "s3://${aws_s3_bucket.lakehouse.bucket}/control/gold_watermark.json"
    "--INCREMENTAL_MODE"                 = tostring(var.gold_incremental_mode)
    "--ONE_MACHINE_LIMIT_MB"             = "1000"
    "--enable-glue-datacatalog"          = "true"
    "--enable-metrics"                   = "true"
    "--enable-job-insights"              = "true"
    "--enable-observability-metrics"     = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.lakehouse.bucket}/spark-logs/"
    "--job-bookmark-option"              = "job-bookmark-disable"
    "--datalake-formats"                 = "iceberg"
    "--conf"                             = local.iceberg_conf
  }

  execution_property { max_concurrent_runs = 1 }
}
