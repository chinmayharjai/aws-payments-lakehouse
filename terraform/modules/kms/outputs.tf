output "data_key_arn" {
  value = aws_kms_key.data.arn
}

output "data_key_alias" {
  value = aws_kms_alias.data.name
}

output "pii_mapping_key_arn" {
  description = "Separate from data_key so re-identification can be revoked without breaking the pipeline."
  value       = aws_kms_key.pii_mapping.arn
}

output "pii_mapping_key_alias" {
  value = aws_kms_alias.pii_mapping.name
}
