# dbt runs inside the VPC as the last step of the pipeline. The VPC has no route
# to the internet, so the build takes everything it needs - Python, dbt, its
# packages and this project - from one zip made by scripts/build_dbt_bundle.sh.

locals {
  dbt_bundle = "${path.module}/../build/dbt_bundle.zip"
}

resource "aws_s3_object" "dbt_bundle" {
  bucket      = aws_s3_bucket.lakehouse.id
  key         = "dbt-bundle/dbt_bundle.zip"
  source      = local.dbt_bundle
  source_hash = fileexists(local.dbt_bundle) ? filemd5(local.dbt_bundle) : null

  lifecycle {
    precondition {
      condition     = fileexists(local.dbt_bundle)
      error_message = "Run scripts/build_dbt_bundle.sh first; it creates build/dbt_bundle.zip."
    }
  }
}

resource "aws_cloudwatch_log_group" "dbt" {
  name              = "/aws/codebuild/${var.project_name}-dbt"
  retention_in_days = 30
}

resource "aws_codebuild_project" "dbt" {
  name          = "${var.project_name}-dbt"
  description   = "dbt build (seed, models, tests) and dbt docs against private Redshift"
  service_role  = aws_iam_role.dbt.arn
  build_timeout = 15

  source {
    type      = "S3"
    location  = "${aws_s3_bucket.lakehouse.bucket}/${aws_s3_object.dbt_bundle.key}"
    buildspec = file("${path.module}/../dbt_project/buildspec.yml")
  }

  artifacts { type = "NO_ARTIFACTS" }

  environment {
    compute_type = "BUILD_GENERAL1_SMALL"
    image        = "aws/codebuild/amazonlinux-x86_64-standard:5.0"
    type         = "LINUX_CONTAINER"

    environment_variable {
      name  = "REDSHIFT_HOST"
      value = aws_redshiftserverless_workgroup.lakehouse.endpoint[0].address
    }
    environment_variable {
      name  = "REDSHIFT_USER"
      type  = "SECRETS_MANAGER"
      value = "${aws_secretsmanager_secret.redshift_credentials.name}:username"
    }
    environment_variable {
      name  = "REDSHIFT_PASSWORD"
      type  = "SECRETS_MANAGER"
      value = "${aws_secretsmanager_secret.redshift_credentials.name}:password"
    }
    environment_variable {
      name  = "DOCS_URI"
      value = "s3://${aws_s3_bucket.lakehouse.bucket}/dbt-docs"
    }
  }

  vpc_config {
    vpc_id             = aws_vpc.lakehouse.id
    subnets            = [aws_subnet.lakehouse_a.id, aws_subnet.lakehouse_b.id]
    security_group_ids = [aws_security_group.warehouse_clients.id]
  }

  logs_config {
    cloudwatch_logs { group_name = aws_cloudwatch_log_group.dbt.name }
  }

  depends_on = [
    aws_iam_role_policy.dbt,
    aws_vpc_endpoint.s3,
    aws_vpc_endpoint.logs,
    aws_vpc_endpoint.secretsmanager,
  ]
}

data "aws_iam_policy_document" "dbt_assume_role" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["codebuild.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "dbt" {
  name               = "${var.project_name}-dbt-role"
  assume_role_policy = data.aws_iam_policy_document.dbt_assume_role.json
}

data "aws_iam_policy_document" "dbt" {
  statement {
    sid       = "ReadBundle"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${aws_s3_bucket.lakehouse.arn}/dbt-bundle/*"]
  }
  statement {
    sid       = "WriteDocs"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.lakehouse.arn}/dbt-docs/*"]
  }
  statement {
    sid       = "FindBucket"
    actions   = ["s3:GetBucketLocation", "s3:GetBucketAcl", "s3:ListBucket"]
    resources = [aws_s3_bucket.lakehouse.arn]
  }
  statement {
    sid       = "ReadRedshiftCredentials"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.redshift_credentials.arn]
  }
  statement {
    sid       = "WriteLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.dbt.arn}:*"]
  }
  statement {
    sid = "JoinVpc"
    actions = [
      "ec2:CreateNetworkInterface",
      "ec2:DeleteNetworkInterface",
      "ec2:DescribeDhcpOptions",
      "ec2:DescribeNetworkInterfaces",
      "ec2:DescribeSecurityGroups",
      "ec2:DescribeSubnets",
      "ec2:DescribeVpcs",
    ]
    resources = ["*"]
  }
  statement {
    sid       = "UseVpcInterface"
    actions   = ["ec2:CreateNetworkInterfacePermission"]
    resources = ["arn:aws:ec2:${var.aws_region}:${data.aws_caller_identity.current.account_id}:network-interface/*"]
    condition {
      test     = "StringEquals"
      variable = "ec2:AuthorizedService"
      values   = ["codebuild.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "dbt" {
  name   = "${var.project_name}-dbt-policy"
  role   = aws_iam_role.dbt.id
  policy = data.aws_iam_policy_document.dbt.json
}
