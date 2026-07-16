output "table_name" {
  value = aws_dynamodb_table.velocity.name
}

output "table_arn" {
  value = aws_dynamodb_table.velocity.arn
}

output "hash_key" {
  description = "payer_token — the hashed VPA. Never a raw one: a partition key leaks into metrics, error messages and Streams records."
  value       = aws_dynamodb_table.velocity.hash_key
}
