variable "name_prefix" {
  description = "Prefix for bucket names, e.g. upi-lakehouse-dev. Must be globally unique across AWS."
  type        = string
}

variable "environment" {
  description = <<-EOT
    dev or prod. Drives force_destroy and object lock.

    force_destroy is derived from this rather than exposed as its own variable on
    purpose: it lets `terraform destroy` delete a bucket with objects in it, which
    is what a nightly dev teardown needs and what prod must never have. Deriving it
    means prod cannot opt in by editing a tfvars line.
  EOT
  type        = string

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "environment must be dev or prod."
  }
}

variable "tags" {
  type    = map(string)
  default = {}
}

variable "kms_key_arn" {
  description = "Customer-managed key for the PII-bearing buckets (raw, quarantine)."
  type        = string
}

variable "validator_lambda_arn" {
  description = "Validator function to trigger on raw writes. Null skips the notification, which keeps this module standalone-plannable and breaks the s3<->lambda dependency cycle."
  type        = string
  default     = null
}

variable "raw_transition_days" {
  description = "Days before raw objects move to STANDARD_IA. IA has a 30-day minimum billing duration, so anything below 30 costs more than it saves."
  type        = number
  default     = 30

  validation {
    condition     = var.raw_transition_days == 0 || var.raw_transition_days >= 30
    error_message = "STANDARD_IA has a 30-day minimum billing duration; transitioning earlier costs more than leaving objects in Standard. Use 0 to disable."
  }
}

variable "raw_expiration_days" {
  description = "Days before raw objects are deleted. 0 disables expiry. Raw is the source of truth, so prod normally keeps it."
  type        = number
  default     = 0
}

variable "silver_transition_days" {
  type    = number
  default = 90

  validation {
    condition     = var.silver_transition_days == 0 || var.silver_transition_days >= 30
    error_message = "STANDARD_IA has a 30-day minimum billing duration. Use 0 to disable."
  }
}

variable "quarantine_expiration_days" {
  description = <<-EOT
    Days before quarantined objects expire.

    This is a compliance decision disguised as a cost setting. Quarantine holds
    rejected events including their un-tokenized VPAs, so it is both evidence and
    PII. Too short and you cannot answer "why was this rejected last quarter"; too
    long and you are retaining personal data with no purpose, which is its own
    problem.
  EOT
  type        = number
  default     = 90
}

variable "noncurrent_version_retention_days" {
  description = "Days to keep non-current versions. Without expiry, versioning is an unbounded storage bill."
  type        = number
  default     = 30
}
