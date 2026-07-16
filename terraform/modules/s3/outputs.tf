output "bucket_names" {
  description = "Layer -> bucket name."
  value       = { for k, b in aws_s3_bucket.this : k => b.id }
}

output "bucket_arns" {
  description = "Layer -> bucket ARN. The IAM module scopes policies to these, which is the point of separate buckets."
  value       = { for k, b in aws_s3_bucket.this : k => b.arn }
}

output "raw_bucket_name" {
  value = aws_s3_bucket.this["raw"].id
}

output "raw_bucket_arn" {
  value = aws_s3_bucket.this["raw"].arn
}

output "quarantine_bucket_name" {
  value = aws_s3_bucket.this["quarantine"].id
}

output "quarantine_bucket_arn" {
  value = aws_s3_bucket.this["quarantine"].arn
}

output "silver_bucket_arn" {
  value = aws_s3_bucket.this["silver"].arn
}

output "gold_bucket_arn" {
  value = aws_s3_bucket.this["gold"].arn
}
