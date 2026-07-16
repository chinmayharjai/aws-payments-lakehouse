output "function_arn" {
  value = aws_lambda_function.validator.arn
}

output "function_name" {
  value = aws_lambda_function.validator.function_name
}

output "dlq_arn" {
  value = aws_sqs_queue.dlq.arn
}

output "dlq_name" {
  value = aws_sqs_queue.dlq.name
}

output "dlq_url" {
  value = aws_sqs_queue.dlq.url
}
