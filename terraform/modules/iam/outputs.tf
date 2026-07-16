output "validator_role_arn" {
  value = aws_iam_role.validator.arn
}

output "validator_role_name" {
  value = aws_iam_role.validator.name
}

output "spark_etl_role_arn" {
  value = aws_iam_role.spark_etl.arn
}

output "pii_mapping_reader_role_arn" {
  description = "Assume this to re-identify a token. A separate, auditable act — it appears in CloudTrail as a distinct AssumeRole rather than as one GetObject among millions."
  value       = aws_iam_role.pii_mapping_reader.arn
}

output "role_names" {
  description = "Every role this module creates. security/audit_evidence.md builds the data-access matrix from these."
  value = {
    validator          = aws_iam_role.validator.name
    spark_etl          = aws_iam_role.spark_etl.name
    pii_mapping_reader = aws_iam_role.pii_mapping_reader.name
  }
}
