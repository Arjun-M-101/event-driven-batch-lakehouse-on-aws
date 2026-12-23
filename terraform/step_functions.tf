locals {
  # Comment lines are dropped; one list entry per SQL statement.
  load_sql = [
    for statement in split(";", replace(file("${path.module}/../redshift/load_gold.sql"), "/(?m)^--.*$/", "")) :
    replace(replace(trimspace(statement), "BUCKET", aws_s3_bucket.lakehouse.bucket), "LOAD_ROLE", aws_iam_role.redshift_s3_role.arn)
    if trimspace(statement) != ""
  ]
  # JSONata puts the name of the running execution into the S3 path.
  load_expression = "{% $map(${jsonencode(local.load_sql)}, function($sql) { $replace($sql, 'RUN_ID', $states.context.Execution.Name) }) %}"
}

resource "aws_sfn_state_machine" "batch_pipeline" {
  name     = "${var.project_name}-batch-pipeline"
  role_arn = aws_iam_role.sfn_execution_role.arn

  definition = templatefile("${path.module}/../step_functions/state_machine.json", {
    etl_job_name        = aws_glue_job.etl.name
    redshift_workgroup  = aws_redshiftserverless_workgroup.lakehouse.workgroup_name
    redshift_database   = aws_redshiftserverless_namespace.lakehouse.db_name
    redshift_secret_arn = aws_secretsmanager_secret.redshift_credentials.arn
    load_statements     = trimsuffix(trimprefix(jsonencode(local.load_expression), "\""), "\"")
    dbt_project_name    = aws_codebuild_project.dbt.name
    sns_topic_arn       = aws_sns_topic.pipeline_alerts.arn
  })

  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.sfn_logs.arn}:*"
    include_execution_data = true
    level                  = "ALL"
  }

  depends_on = [
    aws_cloudwatch_log_resource_policy.sfn_log_delivery,
    aws_redshiftdata_statement.bootstrap_gold_stage_table,
  ]
}

resource "aws_cloudwatch_log_group" "sfn_logs" {
  name              = "/aws/vendedlogs/states/${var.project_name}-batch-pipeline"
  retention_in_days = 30
}

data "aws_iam_policy_document" "sfn_log_delivery" {
  statement {
    sid    = "SfnLogDelivery"
    effect = "Allow"

    principals {
      type        = "Service"
      identifiers = ["delivery.logs.amazonaws.com"]
    }

    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]

    resources = ["${aws_cloudwatch_log_group.sfn_logs.arn}:*"]
  }
}

resource "aws_cloudwatch_log_resource_policy" "sfn_log_delivery" {
  policy_name     = "${var.project_name}-sfn-log-delivery"
  policy_document = data.aws_iam_policy_document.sfn_log_delivery.json
}
