# Terraform Infrastructure for Luxury Retail Serverless Pipeline
# Epic P5-T3: IaC for S3 bucket, Lambda function, EventBridge rule

terraform {
  required_version = ">= 1.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# ============================================
# DATA LAYER: S3 Buckets (Raw, Silver, Gold)
# ============================================

resource "aws_s3_bucket" "luxury_raw" {
  bucket        = "luxury-retail-data-raw-${var.environment}"
  force_destroy = true

  tags = {
    Name        = "Luxury Retail Raw Data Lake"
    Environment = var.environment
    Purpose     = "Clickstream and POS raw data ingestion"
  }
}

resource "aws_s3_bucket" "luxury_silver" {
  bucket        = "luxury-retail-data-silver-${var.environment}"
  force_destroy = true

  tags = {
    Name        = "Luxury Retail Silver Layer"
    Environment = var.environment
    Purpose     = "Standardized demand data for modeling"
  }
}

resource "aws_s3_bucket" "luxury_gold" {
  bucket        = "luxury-retail-data-gold-${var.environment}"
  force_destroy = true

  tags = {
    Name        = "Luxury Retail Gold Layer"
    Environment = var.environment
    Purpose     = "Demand forecast outputs and supply recommendations"
  }
}

# Lifecycle policies to manage storage costs
resource "aws_s3_bucket_lifecycle_configuration" "raw_lifecycle" {
  bucket = aws_s3_bucket.luxury_raw.id

  rule {
    id     = "transition_to_glacier"
    status = "Enabled"

    transition {
      days          = 90
      storage_class = "GLACIER"
    }

    expiration {
      days = 730
    }
  }
}

# ============================================
# COMPUTE LAYER: Lambda Functions
# ============================================

resource "aws_lambda_function" "clickstream_ingester" {
  filename         = "lambda_payload.zip"
  function_name    = "luxury-clickstream-ingester"
  role             = aws_iam_role.lambda_role.arn
  handler          = "index.handler"
  runtime          = "python3.12"
  timeout          = 300
  memory_size      = 512

  environment {
    variables = {
      S3_BUCKET     = aws_s3_bucket.luxury_raw.id
      ENVIRONMENT   = var.environment
      PARTITION_KEY = "yyyy/mm/dd/partition"
    }
  }

  tags = {
    Name        = "Clickstream Ingestion Lambda"
    Environment = var.environment
  }
}

# ============================================
# EVENT LAYER: EventBridge Rules
# ============================================

resource "aws_cloudwatch_event_rule" "spark_trigger" {
  name                = "luxury-spark-serverless-trigger"
  description       = "Triggers Databricks Serverless jobs on data arrival"
  schedule_expression = "rate(5 minutes)"
}

resource "aws_cloudwatch_event_target" "spark_job_target" {
  rule      = aws_cloudwatch_event_rule.spark_trigger.name
  target_id = "databricks-serverless-job"
  arn       = var.databricks_serverless_job_arn
}

# ============================================
# IAM ROLE for Lambda
# ============================================

resource "aws_iam_role" "lambda_role" {
  name = "luxury-retail-lambda-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "lambda.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

# ============================================
# VARIABLES
# ============================================

variable "aws_region" {
  description = "AWS region for infrastructure deployment"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment (dev/staging/prod)"
  type        = string
  default     = "dev"
}

variable "databricks_serverless_job_arn" {
  description = "ARN of the Databricks Serverless job to trigger"
  type        = string
  default     = ""
}