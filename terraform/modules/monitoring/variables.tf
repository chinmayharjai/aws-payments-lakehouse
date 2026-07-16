variable "name_prefix" {
  description = "Prefix for all resource names, e.g. upi-lakehouse-dev."
  type        = string
}

variable "region" {
  description = "Region the dashboard renders metrics for."
  type        = string
}

variable "tags" {
  description = "Tags applied to every taggable resource."
  type        = map(string)
  default     = {}
}

variable "billing_alarm_thresholds_usd" {
  description = <<-EOT
    Ladder of estimated-charge thresholds, in USD. A ladder rather than a single
    ceiling: one alarm at the budget limit fires when it is already too late,
    while 10/25/50 tells you the shape of the problem while you can still turn
    something off.
  EOT
  type        = list(number)
  default     = [10, 25, 50]

  validation {
    condition     = length(var.billing_alarm_thresholds_usd) > 0
    error_message = "At least one billing threshold is required. This is the alarm that protects you from the platform itself; opting out is not a supported configuration."
  }
}

variable "alert_email" {
  description = <<-EOT
    Address subscribed to the SNS alert topic. Empty disables the subscription.

    Note: email subscriptions require the recipient to click a confirmation link.
    Terraform reports the subscription created while it sits in
    PendingConfirmation delivering nothing, so a successful apply is not evidence
    that alerts work.
  EOT
  type        = string
  default     = ""
}

variable "metric_namespace" {
  description = "CloudWatch namespace the validator publishes custom metrics to."
  type        = string
  default     = "UPILakehouse"
}

variable "quarantine_rate_threshold_pct" {
  description = <<-EOT
    Quarantine-rate alarm threshold, in percent.

    The measured baseline is ~1.97% (data/_manifest.json). The default of 5 is
    roughly 2.5x that: high enough that normal variance never fires it, low enough
    that a genuinely broken upstream does. Tightening it toward 3 is reasonable
    once the pipeline has a track record; a threshold nobody trusts gets muted
    within a month.
  EOT
  type        = number
  default     = 5
}

variable "lambda_error_threshold" {
  description = "Errors in a 5-minute window before alarming. Zero would fire on a single transient S3 blip that the retry already handled."
  type        = number
  default     = 5
}

variable "validator_function_name" {
  description = "Name of the validator Lambda to alarm on."
  type        = string
}

variable "dlq_name" {
  description = "Name of the validator's dead-letter queue."
  type        = string
}

variable "log_retention_days" {
  description = <<-EOT
    CloudWatch log retention. Set explicitly because the implicit log group Lambda
    creates on first invocation defaults to "Never expire" — a slowly growing bill,
    and for logs that can contain VPA fragments in error messages, a compliance
    problem nobody chose.
  EOT
  type        = number
  default     = 30

  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653], var.log_retention_days)
    error_message = "Must be a retention value CloudWatch Logs accepts."
  }
}

variable "logs_kms_key_arn" {
  description = "KMS key for log encryption at rest. Null uses the CloudWatch-managed key."
  type        = string
  default     = null
}
