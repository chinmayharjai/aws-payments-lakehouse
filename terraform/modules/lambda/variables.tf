variable "function_name" { type = string }
variable "role_arn" {
  description = "Execution role, created by the iam module. Not created here: roles and functions get reviewed by different people."
  type        = string
}
variable "account_id" { type = string }
variable "tags" {
  type    = map(string)
  default = {}
}

variable "package_path" {
  description = "Path to the deployment zip."
  type        = string
}

variable "package_hash" {
  description = "base64sha256 of the package. Without it Terraform cannot tell that the code changed and will not redeploy."
  type        = string
}

variable "raw_bucket_arn" { type = string }
variable "quarantine_bucket_name" { type = string }

variable "metric_namespace" {
  type    = string
  default = "UPILakehouse"
}

variable "timeout_seconds" {
  description = <<-EOT
    Function timeout.

    Must exceed the time to stream and validate the largest batch (~25K events).
    Too low and large batches fail with a timeout that looks exactly like a code
    bug; too high and a genuinely hung invocation burns billed duration for the
    full window before anyone finds out.
  EOT
  type        = number
  default     = 120

  validation {
    condition     = var.timeout_seconds > 0 && var.timeout_seconds <= 900
    error_message = "Lambda timeout must be between 1 and 900 seconds."
  }
}

variable "memory_mb" {
  description = <<-EOT
    Memory, which on Lambda also allocates CPU proportionally.

    Counter-intuitively, raising this often lowers cost: at 512MB a batch might
    take 40s, at 1024MB 18s — same GB-seconds, half the wall clock, and fewer
    concurrent executions needed to keep up. 1024 is a starting point to tune with
    real duration metrics, not a considered optimum.
  EOT
  type        = number
  default     = 1024
}

variable "reserved_concurrency" {
  description = <<-EOT
    Concurrency cap. -1 means unreserved.

    This is a blast-radius control, not a performance setting. The pipeline writes
    336 partitions; if a backfill re-uploads all of them at once, an unreserved
    function scales to the account limit (1000) and every one of those invocations
    calls S3 and CloudWatch. Capping it bounds the spend and stops the validator
    starving every other function in the account of concurrency.
  EOT
  type        = number
  default     = 50
}

variable "dlq_retention_seconds" {
  description = <<-EOT
    How long failed batches survive in the DLQ. Max 14 days.

    A compliance setting wearing an operations costume: DLQ messages contain S3
    events for batches of un-tokenized payments, and failure context can include
    the offending record. Long enough to investigate, not so long that PII sits in
    a queue nobody remembers.
  EOT
  type        = number
  default     = 1209600

  validation {
    condition     = var.dlq_retention_seconds >= 60 && var.dlq_retention_seconds <= 1209600
    error_message = "SQS retention must be between 60 and 1209600 seconds (14 days)."
  }
}

variable "log_level" {
  type    = string
  default = "INFO"

  validation {
    condition     = contains(["DEBUG", "INFO", "WARNING", "ERROR"], var.log_level)
    error_message = "log_level must be DEBUG, INFO, WARNING or ERROR."
  }
}

variable "enable_xray" {
  description = "X-Ray tracing. Off in dev (it bills per trace and there is nothing to trace); on in prod."
  type        = bool
  default     = false
}

variable "log_group_dependency" {
  description = "The monitoring module's log group. Forces ordering so Lambda does not create its own with 'Never expire' on first invocation."
  type        = any
  default     = null
}
