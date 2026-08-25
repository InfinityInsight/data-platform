output "s3_bucket_name" {
  description = "Data platform S3 bucket name"
  value       = aws_s3_bucket.data_platform.bucket
}

output "s3_bucket_arn" {
  description = "Data platform S3 bucket ARN"
  value       = aws_s3_bucket.data_platform.arn
}

output "data_engineer_role_arn" {
  description = "Data Engineer IAM role ARN"
  value       = aws_iam_role.data_engineer.arn
}

output "data_architect_role_arn" {
  description = "Data Architect IAM role ARN"
  value       = aws_iam_role.data_architect.arn
}