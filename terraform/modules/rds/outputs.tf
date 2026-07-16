output "endpoint" {
  value = aws_db_instance.this.endpoint
}

output "address" {
  value = aws_db_instance.this.address
}

output "port" {
  value = aws_db_instance.this.port
}

output "database_name" {
  value = aws_db_instance.this.db_name
}

output "master_secret_arn" {
  description = "AWS-managed master credential. Rotated automatically. Not for application use."
  value       = aws_db_instance.this.master_user_secret[0].secret_arn
}

output "app_secret_arn" {
  description = "Least-privilege application credential. This is the one the ETL reads."
  value       = aws_secretsmanager_secret.app_user.arn
}

output "app_secret_name" {
  value = aws_secretsmanager_secret.app_user.name
}
