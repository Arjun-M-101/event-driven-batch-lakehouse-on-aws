# The state machine e-mails its own failures. These alarms cover what it cannot
# report itself: a run that hangs until the timeout, and a trigger that never
# started a run.

resource "aws_cloudwatch_metric_alarm" "pipeline_timed_out" {
  alarm_name          = "${var.project_name}-pipeline-timed-out"
  alarm_description   = "A pipeline run passed the two-hour limit and was stopped"
  namespace           = "AWS/States"
  metric_name         = "ExecutionsTimedOut"
  dimensions          = { StateMachineArn = aws_sfn_state_machine.batch_pipeline.arn }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "trigger_errors" {
  alarm_name          = "${var.project_name}-trigger-errors"
  alarm_description   = "The upload trigger Lambda failed, so a file may not have been processed"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.trigger_pipeline.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
}

resource "aws_cloudwatch_dashboard" "pipeline" {
  dashboard_name = "${var.project_name}-pipeline"
  dashboard_body = jsonencode({
    widgets = [
      {
        type = "metric", x = 0, y = 0, width = 12, height = 6
        properties = {
          title = "Pipeline runs", region = var.aws_region, stat = "Sum", period = 300, view = "timeSeries"
          metrics = [for name in ["ExecutionsStarted", "ExecutionsSucceeded", "ExecutionsFailed", "ExecutionsTimedOut"] :
          ["AWS/States", name, "StateMachineArn", aws_sfn_state_machine.batch_pipeline.arn]]
        }
      },
      {
        type = "metric", x = 12, y = 0, width = 12, height = 6
        properties = {
          title   = "Run time (ms)", region = var.aws_region, stat = "Maximum", period = 300, view = "timeSeries"
          metrics = [["AWS/States", "ExecutionTime", "StateMachineArn", aws_sfn_state_machine.batch_pipeline.arn]]
        }
      },
      {
        type = "metric", x = 0, y = 6, width = 12, height = 6
        properties = {
          title   = "Redshift compute (RPU-seconds)", region = var.aws_region, stat = "Sum", period = 300, view = "timeSeries"
          metrics = [["AWS/Redshift-Serverless", "ComputeSeconds", "Workgroup", aws_redshiftserverless_workgroup.lakehouse.workgroup_name]]
        }
      },
      {
        type = "metric", x = 12, y = 6, width = 12, height = 6
        properties = {
          title = "dbt builds", region = var.aws_region, stat = "Sum", period = 300, view = "timeSeries"
          metrics = [for name in ["SucceededBuilds", "FailedBuilds"] :
          ["AWS/CodeBuild", name, "ProjectName", aws_codebuild_project.dbt.name]]
        }
      },
    ]
  })
}
