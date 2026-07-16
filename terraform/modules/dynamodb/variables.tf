variable "name_prefix" { type = string }
variable "tags" {
  type    = map(string)
  default = {}
}

variable "kms_key_arn" {
  description = "Customer-managed key. The AWS-owned default is free but invisible — you cannot audit its use or revoke it."
  type        = string
}

variable "billing_mode" {
  description = <<-EOT
    PAY_PER_REQUEST or PROVISIONED.

    On-demand by default: UPI traffic swings ~4x between the 04:00 trough and the
    20:00 peak, so provisioned capacity means paying for peak all day or being
    throttled at peak. Autoscaling reacts in minutes to spikes that last seconds.
  EOT
  type        = string
  default     = "PAY_PER_REQUEST"

  validation {
    condition     = contains(["PAY_PER_REQUEST", "PROVISIONED"], var.billing_mode)
    error_message = "billing_mode must be PAY_PER_REQUEST or PROVISIONED."
  }
}

variable "read_capacity" {
  description = "Base RCU when PROVISIONED. Ignored otherwise."
  type        = number
  default     = 5
}

variable "write_capacity" {
  description = "Base WCU when PROVISIONED. Ignored otherwise."
  type        = number
  default     = 5
}

variable "point_in_time_recovery" {
  description = "PITR for the last 35 days. Off in dev — this table is TTL-expiring counters that rebuild from silver, so the recovery story is 'rerun the job'."
  type        = bool
  default     = false
}

variable "deletion_protection" {
  type    = bool
  default = false
}

variable "alerts_topic_arn" {
  description = "SNS topic for the throttling alarm. Null skips it."
  type        = string
  default     = null
}
