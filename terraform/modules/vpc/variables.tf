variable "name_prefix" { type = string }
variable "region" { type = string }
variable "tags" {
  type    = map(string)
  default = {}
}

variable "vpc_cidr" {
  type    = string
  default = "10.20.0.0/16"

  validation {
    condition     = can(cidrhost(var.vpc_cidr, 0))
    error_message = "vpc_cidr must be a valid CIDR block."
  }
}

variable "az_count" {
  description = <<-EOT
    Availability zones to span.

    2 is the minimum RDS accepts for a subnet group — it requires subnets in at
    least two AZs even for a single-AZ instance, because a failover has to have
    somewhere to go. Dev uses 2; prod uses 3 so losing one AZ still leaves a quorum.
  EOT
  type        = number
  default     = 2

  validation {
    condition     = var.az_count >= 2 && var.az_count <= 4
    error_message = "az_count must be between 2 and 4. RDS subnet groups require at least 2 AZs."
  }
}

variable "enable_nat_gateway" {
  description = <<-EOT
    Whether to create NAT gateways (~$32/mo each plus per-GB).

    Defaults FALSE, and that is the correct architecture rather than a saving.
    Nothing in the private subnets needs internet egress: the only outbound calls
    are to S3, KMS, Secrets Manager and CloudWatch, and all four have VPC endpoints.
    A NAT gateway would exist purely to give the database a route to the internet it
    must never use — costing money AND weakening the posture.
  EOT
  type        = bool
  default     = false
}

variable "enable_interface_endpoints" {
  description = <<-EOT
    Interface endpoints for Secrets Manager, KMS, CloudWatch and Logs (~$7/mo each).

    These are what let a Lambda-in-VPC reach AWS APIs with no NAT at all — cheaper
    than NAT and strictly more secure, since the traffic never has a route off AWS.
    Off in dev (nothing runs in the VPC there); on in prod.
  EOT
  type        = bool
  default     = false
}

variable "enable_flow_logs" {
  description = "VPC flow logs to S3. Off in dev, on in prod."
  type        = bool
  default     = false
}

variable "flow_logs_bucket_arn" {
  description = "S3 destination for flow logs. Required when enable_flow_logs is true."
  type        = string
  default     = null
}
