terraform {
  # 1.10 brought S3 state locking without a DynamoDB table.
  required_version = ">= 1.10.0"

  # The bucket comes from bootstrap/github-oidc.yaml and is passed at init time:
  #   terraform init -backend-config="bucket=youtube-lakehouse-tfstate-<account id>"
  backend "s3" {
    key          = "lakehouse/terraform.tfstate"
    region       = "ap-south-1"
    encrypt      = true
    use_lockfile = true
  }

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.60"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.7"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.7"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}
