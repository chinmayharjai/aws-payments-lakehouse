output "vpc_id" {
  value = aws_vpc.this.id
}

output "vpc_cidr" {
  value = aws_vpc.this.cidr_block
}

output "private_subnet_ids" {
  value = aws_subnet.private[*].id
}

output "rds_security_group_id" {
  description = "Has no egress rules, deliberately — see the note in main.tf."
  value       = aws_security_group.rds.id
}

output "app_security_group_id" {
  description = "Attach to anything that needs to reach the database. Membership of this SG is the allowlist."
  value       = aws_security_group.app.id
}

output "s3_endpoint_id" {
  value = aws_vpc_endpoint.s3.id
}
