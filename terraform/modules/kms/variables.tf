variable "name_prefix" { type = string }
variable "tags" {
  type    = map(string)
  default = {}
}

variable "deletion_window_days" {
  description = <<-EOT
    Days KMS waits before actually deleting a scheduled key. 7 is the minimum, 30
    the maximum.

    This is the last line of defence against a catastrophic mistake: deleting a key
    permanently destroys every object encrypted under it, with no recovery of any
    kind. 30 in prod means a month to notice. Dev uses 7 so teardowns are quick,
    because dev data is regenerable in 232 seconds.
  EOT
  type        = number
  default     = 30

  validation {
    condition     = var.deletion_window_days >= 7 && var.deletion_window_days <= 30
    error_message = "KMS requires a deletion window between 7 and 30 days."
  }
}

variable "pii_decrypt_role_arn_patterns" {
  description = <<-EOT
    ARN patterns permitted to decrypt the PII mapping key. Everything else is
    denied by the key policy itself.

    Defaults to empty, meaning only the account root can decrypt. That is the
    correct default for a re-identification key: access is something you add
    deliberately, in a diff someone reviews, not something you inherit.
  EOT
  type        = list(string)
  default     = []
}
