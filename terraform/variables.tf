variable "project" {
  type    = string
  default = "upi-lakehouse"
}

variable "environment" {
  description = "dev or prod. Drives every safety default in the stack."
  type        = string

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "environment must be dev or prod."
  }
}

variable "region" {
  type    = string
  default = "ap-south-1"
  # Mumbai. UPI is an Indian payment rail and payment data is subject to the RBI's
  # data-localisation directive, which requires storage within India. The region is
  # a compliance constraint here, not a latency preference.
}

variable "cost_center" {
  type    = string
  default = "data-platform"
}

# --- Monitoring -------------------------------------------------------------

variable "billing_alarm_thresholds_usd" {
  type    = list(number)
  default = [10, 25, 50]
}

variable "alert_email" {
  description = "Requires clicking a confirmation link. A successful apply is not evidence that alerts work."
  type        = string
  default     = ""
}

variable "quarantine_rate_threshold_pct" {
  description = "Measured baseline is ~1.97% (data/_manifest.json)."
  type        = number
  default     = 5
}

variable "log_retention_days" {
  type    = number
  default = 30
}

variable "enable_xray" {
  type    = bool
  default = false
}

variable "log_level" {
  type    = string
  default = "INFO"
}

# --- KMS --------------------------------------------------------------------

variable "kms_deletion_window_days" {
  description = "Last defence against deleting a key, which permanently destroys everything encrypted under it."
  type        = number
  default     = 30
}

# --- S3 ---------------------------------------------------------------------

variable "raw_transition_days" {
  type    = number
  default = 30
}

variable "raw_expiration_days" {
  description = "0 = never. Must be 0 in prod; raw is the source of truth."
  type        = number
  default     = 0
}

variable "silver_transition_days" {
  type    = number
  default = 90
}

variable "quarantine_expiration_days" {
  description = "A compliance decision disguised as a cost setting — quarantine holds rejected events including un-tokenized VPAs."
  type        = number
  default     = 90
}

variable "noncurrent_version_retention_days" {
  type    = number
  default = 30
}

# --- VPC --------------------------------------------------------------------

variable "vpc_cidr" {
  type    = string
  default = "10.20.0.0/16"
}

variable "az_count" {
  type    = number
  default = 2
}

variable "enable_nat_gateway" {
  description = "Defaults false. Nothing in the private subnets needs internet egress — VPC endpoints cover S3, KMS, Secrets Manager and CloudWatch."
  type        = bool
  default     = false
}

variable "enable_interface_endpoints" {
  type    = bool
  default = false
}

variable "enable_flow_logs" {
  type    = bool
  default = false
}

# --- RDS --------------------------------------------------------------------

variable "rds_instance_class" {
  type    = string
  default = "db.t4g.micro"
}

variable "rds_allocated_storage_gb" {
  type    = number
  default = 20
}

variable "rds_max_allocated_storage_gb" {
  type    = number
  default = 100
}

variable "rds_multi_az" {
  type    = bool
  default = false
}

variable "rds_backup_retention_days" {
  type    = number
  default = 7
}

variable "rds_performance_insights" {
  type    = bool
  default = false
}

# --- DynamoDB ---------------------------------------------------------------

variable "dynamodb_billing_mode" {
  type    = string
  default = "PAY_PER_REQUEST"
}

variable "dynamodb_pitr" {
  type    = bool
  default = false
}

# --- Lambda -----------------------------------------------------------------

variable "lambda_package_path" {
  description = "Deployment zip. Built by `make package` or the CI workflow before apply."
  type        = string
  default     = "../dist/schema_validator.zip"
}

variable "lambda_timeout_seconds" {
  type    = number
  default = 120
}

variable "lambda_memory_mb" {
  type    = number
  default = 1024
}

variable "lambda_reserved_concurrency" {
  description = "Blast-radius control. A backfill re-uploading 336 partitions would otherwise scale to the account limit."
  type        = number
  default     = 50
}

# --- Cross-cutting ----------------------------------------------------------

variable "enable_deletion_protection" {
  description = "Required true in prod (enforced by a check block). Blocks destroy on RDS and DynamoDB."
  type        = bool
  default     = false
}

variable "spark_trusted_principals" {
  description = "Databricks cross-account role ARN or EMR instance profile. Empty produces a role nobody can assume, which is the correct default."
  type        = list(string)
  default     = []
}

variable "spark_external_id" {
  description = "sts:ExternalId for the Databricks trust. Guards the confused-deputy problem."
  type        = string
  default     = null
  sensitive   = true
}

variable "permissions_boundary_arn" {
  description = "Caps what these roles can ever be granted, even by a future attachment."
  type        = string
  default     = null
}
