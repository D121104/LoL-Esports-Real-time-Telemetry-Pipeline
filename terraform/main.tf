terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

# ==========================================
# Provider - LocalStack
# ==========================================
provider "aws" {
  region                      = var.aws_region
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  endpoints {
    s3       = var.localstack_endpoint
    dynamodb = var.localstack_endpoint
    sts      = var.localstack_endpoint
  }

  s3_use_path_style = true
}

# ==========================================
# S3 Bucket - Match Timeline Data Lake
# ==========================================
resource "aws_s3_bucket" "match_data" {
  bucket = var.s3_bucket_name

  tags = {
    Project     = "lol-telemetry"
    Environment = "development"
  }
}

resource "aws_s3_bucket_versioning" "match_data_versioning" {
  bucket = aws_s3_bucket.match_data.id

  versioning_configuration {
    status = "Enabled"
  }
}

# Upload sample match data to S3
resource "aws_s3_object" "sample_match" {
  bucket = aws_s3_bucket.match_data.id
  key    = "raw/lck/2024/match_timeline_sample.json"
  source = "${path.module}/../data/sample-matches/match_timeline_sample.json"
  etag   = filemd5("${path.module}/../data/sample-matches/match_timeline_sample.json")

  tags = {
    DataType = "match-timeline"
    Region   = "LCK"
    Season   = "2024"
  }
}

# ==========================================
# DynamoDB - Match Processing Status Tracker
# ==========================================
resource "aws_dynamodb_table" "match_processing_status" {
  name         = var.dynamodb_table_name
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "matchId"
  range_key    = "processingTimestamp"

  attribute {
    name = "matchId"
    type = "S"
  }

  attribute {
    name = "processingTimestamp"
    type = "N"
  }

  attribute {
    name = "status"
    type = "S"
  }

  global_secondary_index {
    name            = "StatusIndex"
    hash_key        = "status"
    range_key       = "processingTimestamp"
    projection_type = "ALL"
  }

  tags = {
    Project     = "lol-telemetry"
    Environment = "development"
  }
}
