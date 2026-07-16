variable "name_prefix" { type = string }
variable "tags" {
  type    = map(string)
  default = {}
}

variable "raw_bucket_arn" { type = string }
variable "quarantine_bucket_arn" { type = string }
variable "silver_bucket_arn" { type = string }
variable "gold_bucket_arn" { type = string }

variable "kms_key_arn" {
  description = "Key encrypting raw and quarantine."
  type        = string
}

variable "pii_kms_key_arn" {
  description = <<-EOT
    Separate key for the token->VPA mapping table.

    Separate from kms_key_arn on purpose. If the mapping used the same key as raw,
    then anything that can decrypt raw can decrypt the mapping, and the
    tokenization boundary exists only in IAM. Two keys means re-identification
    requires a distinct key grant that can be revoked without breaking the pipeline.
  EOT
  type        = string
}

variable "validator_function_name" { type = string }
variable "dlq_arn" { type = string }
variable "velocity_table_arn" { type = string }
variable "rds_secret_arn" { type = string }

variable "metric_namespace" {
  description = "Namespace the validator may publish to. Scopes the cloudwatch:PutMetricData wildcard AWS requires."
  type        = string
  default     = "UPILakehouse"
}

variable "spark_trusted_principals" {
  description = <<-EOT
    Principals allowed to assume the ETL role — the Databricks cross-account role
    ARN, or an EMR instance profile.

    Defaults to empty, which produces a role nobody can assume. That is the correct
    default: a trust policy is the one thing that should never have a convenient
    fallback.
  EOT
  type        = list(string)
  default     = []
}

variable "spark_external_id" {
  description = "sts:ExternalId for the Databricks trust. Without it, cross-account trust to a published account ID is a confused-deputy problem."
  type        = string
  default     = null
  sensitive   = true
}

variable "permissions_boundary_arn" {
  description = <<-EOT
    Boundary capping what these roles can ever be granted, even by a future policy
    attachment. The difference between "has the right permissions today" and
    "cannot acquire the wrong ones tomorrow".
  EOT
  type        = string
  default     = null
}
