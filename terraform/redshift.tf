# Terraform makes the password unless one is supplied, so nobody has to type,
# store or paste it. It lives in Secrets Manager and in the private state file.
resource "random_password" "redshift" {
  length           = 32
  min_upper        = 1
  min_lower        = 1
  min_numeric      = 1
  override_special = "!*-_"
}

locals {
  redshift_password = coalesce(var.redshift_admin_password, random_password.redshift.result)
}

resource "aws_redshiftserverless_namespace" "lakehouse" {
  namespace_name      = "${var.project_name}-ns"
  db_name             = "youtube_lakehouse"
  admin_username      = var.redshift_admin_username
  admin_user_password = local.redshift_password
  iam_roles           = [aws_iam_role.redshift_s3_role.arn]
}

resource "aws_redshiftserverless_workgroup" "lakehouse" {
  workgroup_name = "${var.project_name}-wg"
  namespace_name = aws_redshiftserverless_namespace.lakehouse.namespace_name
  base_capacity  = 8
  max_capacity   = 16

  subnet_ids = [
    aws_subnet.lakehouse_a.id,
    aws_subnet.lakehouse_b.id,
    aws_subnet.lakehouse_c.id,
  ]
  security_group_ids   = [aws_security_group.redshift_access.id]
  publicly_accessible  = false
  enhanced_vpc_routing = true
}

# Creates the schemas/table shape before the first pipeline run. This makes
# the QuickSight dataset deterministic and gives the load step its two tables.
resource "aws_redshiftdata_statement" "bootstrap_gold_schema" {
  workgroup_name = aws_redshiftserverless_workgroup.lakehouse.workgroup_name
  database       = aws_redshiftserverless_namespace.lakehouse.db_name
  secret_arn     = aws_secretsmanager_secret.redshift_credentials.arn
  statement_name = "${var.project_name}-bootstrap-gold-schema"
  sql            = "CREATE SCHEMA IF NOT EXISTS gold;"

  depends_on = [
    aws_secretsmanager_secret_version.redshift_credentials,
    aws_iam_role_policy.redshift_s3_policy,
  ]
}

resource "aws_redshiftdata_statement" "bootstrap_gold_table" {
  workgroup_name = aws_redshiftserverless_workgroup.lakehouse.workgroup_name
  database       = aws_redshiftserverless_namespace.lakehouse.db_name
  secret_arn     = aws_secretsmanager_secret.redshift_credentials.arn
  statement_name = "${var.project_name}-bootstrap-gold-table"
  sql            = <<-SQL
    CREATE TABLE IF NOT EXISTS gold.category_daily_summary (
      category_id INTEGER,
      category_name VARCHAR(256),
      trending_date DATE,
      region VARCHAR(8),
      video_count BIGINT,
      total_views BIGINT,
      total_likes BIGINT,
      total_dislikes BIGINT,
      total_comments BIGINT,
      avg_views_per_video DOUBLE PRECISION,
      avg_engagement_ratio DOUBLE PRECISION
    );
  SQL

  depends_on = [aws_redshiftdata_statement.bootstrap_gold_schema]
}

# The load copies into this table first. It has the same columns as the live one.
resource "aws_redshiftdata_statement" "bootstrap_gold_stage_table" {
  workgroup_name = aws_redshiftserverless_workgroup.lakehouse.workgroup_name
  database       = aws_redshiftserverless_namespace.lakehouse.db_name
  secret_arn     = aws_secretsmanager_secret.redshift_credentials.arn
  statement_name = "${var.project_name}-bootstrap-gold-stage"
  sql            = "CREATE TABLE IF NOT EXISTS gold.category_daily_summary_stage (LIKE gold.category_daily_summary);"

  depends_on = [aws_redshiftdata_statement.bootstrap_gold_table]
}

# Hard stop on spend: Redshift stops accepting queries for the rest of the day
# after this many RPU-hours. 16 RPU-hours is two hours of active use at 8 RPU.
resource "aws_redshiftserverless_usage_limit" "daily_compute" {
  resource_arn  = aws_redshiftserverless_workgroup.lakehouse.arn
  usage_type    = "serverless-compute"
  period        = "daily"
  amount        = var.redshift_daily_rpu_hours
  breach_action = "deactivate"
}
