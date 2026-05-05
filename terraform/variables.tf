variable "aws_region" {
  description = "AWS region for LocalStack"
  type        = string
  default     = "ap-northeast-2"
}

variable "localstack_endpoint" {
  description = "LocalStack endpoint URL"
  type        = string
  default     = "http://localhost:4566"
}

variable "s3_bucket_name" {
  description = "S3 bucket name for match timeline data"
  type        = string
  default     = "lol-telemetry-data"
}

variable "dynamodb_table_name" {
  description = "DynamoDB table for tracking match processing status"
  type        = string
  default     = "match-processing-status"
}
