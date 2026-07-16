output "alerts_topic_arn" {
  description = "SNS topic every alarm publishes to."
  value       = aws_sns_topic.alerts.arn
}

output "alerts_topic_name" {
  value = aws_sns_topic.alerts.name
}

output "dashboard_name" {
  value = aws_cloudwatch_dashboard.pipeline.dashboard_name
}

output "billing_alarm_names" {
  description = "Confirm these exist in us-east-1, not your stack region — billing metrics are only published there."
  value       = [for a in aws_cloudwatch_metric_alarm.billing : a.alarm_name]
}

output "log_group_name" {
  value = aws_cloudwatch_log_group.validator.name
}
