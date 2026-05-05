output "s3_bucket_name" {
  description = "Name of the S3 bucket for match data"
  value       = aws_s3_bucket.match_data.id
}

output "s3_bucket_arn" {
  description = "ARN of the S3 bucket"
  value       = aws_s3_bucket.match_data.arn
}

output "dynamodb_table_name" {
  description = "Name of the DynamoDB table for processing status"
  value       = aws_dynamodb_table.match_processing_status.name
}

output "dynamodb_table_arn" {
  description = "ARN of the DynamoDB table"
  value       = aws_dynamodb_table.match_processing_status.arn
}
