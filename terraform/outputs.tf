output "environment" {
  value = var.environment
}

output "region" {
  value = var.region
}

output "bucket_names" {
  description = "Layer -> bucket name."
  value       = module.s3.bucket_names
}

output "validator_function_name" {
  value = module.lambda.function_name
}

output "validator_dlq_url" {
  description = "Messages here are batches never processed at all — see runbooks/lambda_failure_recovery.md."
  value       = module.lambda.dlq_url
}

output "velocity_table_name" {
  value = module.dynamodb.table_name
}

output "rds_endpoint" {
  value = module.rds.endpoint
}

output "rds_app_secret_arn" {
  description = "Least-privilege application credential. The ETL reads this at runtime; it is never in a job parameter."
  value       = module.rds.app_secret_arn
}

output "spark_etl_role_arn" {
  value = module.iam.spark_etl_role_arn
}

output "pii_mapping_reader_role_arn" {
  description = "Assuming this is what re-identification looks like in CloudTrail — a distinct event, not one GetObject among millions."
  value       = module.iam.pii_mapping_reader_role_arn
}

output "alerts_topic_arn" {
  value = module.monitoring.alerts_topic_arn
}

output "billing_alarm_names" {
  description = "In us-east-1, not the stack region. Billing metrics are only published there."
  value       = module.monitoring.billing_alarm_names
}

output "dashboard_url" {
  value = "https://${var.region}.console.aws.amazon.com/cloudwatch/home?region=${var.region}#dashboards:name=${module.monitoring.dashboard_name}"
}

output "data_access_matrix" {
  description = <<-EOT
    Role -> what it can reach. security/audit_evidence.md renders this as the
    regulator-facing matrix; emitting it from Terraform means it is derived from
    the code that grants the access rather than maintained by hand next to it.
  EOT
  value = {
    (module.iam.role_names.validator) = {
      read  = [module.s3.raw_bucket_name]
      write = [module.s3.quarantine_bucket_name, "cloudwatch:${var.project}"]
      note  = "Cannot read quarantine. Cannot see silver or gold. Cannot write raw."
    }
    (module.iam.role_names.spark_etl) = {
      read  = [module.s3.raw_bucket_name, module.s3.bucket_names["silver"]]
      write = [module.s3.bucket_names["silver"], module.s3.bucket_names["gold"], module.dynamodb.table_name]
      note  = "Writes the PII mapping but cannot read it back. Cannot write raw."
    }
    (module.iam.role_names.pii_mapping_reader) = {
      read  = ["${module.s3.bucket_names["silver"]}/pii_mapping/*"]
      write = []
      note  = "The only principal that can decrypt the re-identification key. Enforced in the key policy, not just IAM."
    }
  }
}
