/*
  VPC with private subnets for RDS.

  The point of this module is one sentence: the database has no route to the
  internet and no public IP, ever. Everything else here is in service of that,
  including the parts that look like cost optimisation.
*/

data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs = slice(data.aws_availability_zones.available.names, 0, var.az_count)

  # /20 per subnet: 4,091 usable addresses. Generous, and deliberately so —
  # resizing a subnet means recreating it, which means recreating the RDS instance
  # inside it. The cost of over-allocating private RFC1918 space is zero.
  private_cidrs = [for i in range(var.az_count) : cidrsubnet(var.vpc_cidr, 4, i)]
  public_cidrs  = [for i in range(var.az_count) : cidrsubnet(var.vpc_cidr, 4, i + 8)]
}

resource "aws_vpc" "this" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  # Both required for the RDS endpoint to resolve, and for interface VPC endpoints
  # to work via private DNS. Without dns_hostnames, the endpoints below resolve to
  # public IPs and the whole private-networking design silently reverts to routing
  # over the internet.

  tags = merge(var.tags, { Name = "${var.name_prefix}-vpc" })
}

resource "aws_subnet" "private" {
  count = var.az_count

  vpc_id                  = aws_vpc.this.id
  cidr_block              = local.private_cidrs[count.index]
  availability_zone       = local.azs[count.index]
  map_public_ip_on_launch = false

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-private-${local.azs[count.index]}"
    Tier = "private"
  })
}

resource "aws_subnet" "public" {
  count = var.enable_nat_gateway ? var.az_count : 0

  vpc_id                  = aws_vpc.this.id
  cidr_block              = local.public_cidrs[count.index]
  availability_zone       = local.azs[count.index]
  map_public_ip_on_launch = false
  # Even in the public subnets. Anything needing a public IP gets one explicitly;
  # nothing should acquire one by being launched in the wrong place.

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-public-${local.azs[count.index]}"
    Tier = "public"
  })
}

resource "aws_internet_gateway" "this" {
  count = var.enable_nat_gateway ? 1 : 0

  vpc_id = aws_vpc.this.id
  tags   = merge(var.tags, { Name = "${var.name_prefix}-igw" })
}

resource "aws_eip" "nat" {
  count = var.enable_nat_gateway ? var.az_count : 0

  domain     = "vpc"
  depends_on = [aws_internet_gateway.this]
  tags       = merge(var.tags, { Name = "${var.name_prefix}-nat-eip-${count.index}" })
}

resource "aws_nat_gateway" "this" {
  count = var.enable_nat_gateway ? var.az_count : 0

  allocation_id = aws_eip.nat[count.index].id
  subnet_id     = aws_subnet.public[count.index].id
  depends_on    = [aws_internet_gateway.this]

  tags = merge(var.tags, { Name = "${var.name_prefix}-nat-${local.azs[count.index]}" })

  # NAT gateways are ~$32/month each plus per-GB processing, and this module
  # defaults them OFF (enable_nat_gateway = false).
  #
  # That is not a shortcut — it is the correct architecture here. Nothing in the
  # private subnets needs to reach the internet: the only outbound calls are to S3,
  # KMS, Secrets Manager and CloudWatch, and all four have VPC endpoints below. A
  # NAT gateway would exist purely to give the database a route to the internet it
  # must never use. Turning it on costs money AND weakens the security posture,
  # which is a rare combination.
  #
  # It stays togglable because a future component (an ECS task pulling from a
  # public registry) might genuinely need egress.
}

# --- Route tables -----------------------------------------------------------

resource "aws_route_table" "private" {
  count = var.az_count

  vpc_id = aws_vpc.this.id
  tags   = merge(var.tags, { Name = "${var.name_prefix}-private-rt-${local.azs[count.index]}" })
}

resource "aws_route" "private_nat" {
  count = var.enable_nat_gateway ? var.az_count : 0

  route_table_id         = aws_route_table.private[count.index].id
  destination_cidr_block = "0.0.0.0/0"
  nat_gateway_id         = aws_nat_gateway.this[count.index].id
}

resource "aws_route_table_association" "private" {
  count = var.az_count

  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private[count.index].id
}

resource "aws_route_table" "public" {
  count = var.enable_nat_gateway ? 1 : 0

  vpc_id = aws_vpc.this.id
  tags   = merge(var.tags, { Name = "${var.name_prefix}-public-rt" })
}

resource "aws_route" "public_igw" {
  count = var.enable_nat_gateway ? 1 : 0

  route_table_id         = aws_route_table.public[0].id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.this[0].id
}

resource "aws_route_table_association" "public" {
  count = var.enable_nat_gateway ? var.az_count : 0

  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public[0].id
}

# --- VPC endpoints ----------------------------------------------------------

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.this.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = aws_route_table.private[*].id

  tags = merge(var.tags, { Name = "${var.name_prefix}-s3-endpoint" })

  # A gateway endpoint is FREE and routes S3 traffic over the AWS backbone rather
  # than the internet. There is no argument against having one. Without it, S3
  # traffic from a private subnet either fails (no NAT) or traverses a NAT gateway
  # at $0.045/GB — and this pipeline moves 345MB per generated batch, so that adds
  # up while buying nothing.
}

resource "aws_vpc_endpoint" "interface" {
  for_each = var.enable_interface_endpoints ? toset(["secretsmanager", "kms", "monitoring", "logs"]) : toset([])

  vpc_id              = aws_vpc.this.id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = aws_subnet.private[*].id
  security_group_ids  = [aws_security_group.endpoints.id]
  private_dns_enabled = true

  tags = merge(var.tags, { Name = "${var.name_prefix}-${each.key}-endpoint" })

  # Interface endpoints are ~$7/month each plus per-GB — real money, unlike the S3
  # gateway. They are what let a Lambda-in-VPC reach Secrets Manager and KMS with
  # no NAT gateway at all, which is both cheaper than NAT and strictly more secure:
  # the traffic never has a route off AWS.
  #
  # Off by default in dev (the validator does not run in the VPC there); on in
  # prod. private_dns_enabled is what makes this transparent — boto3 resolves the
  # normal endpoint name to the private IP with no code change.
}

resource "aws_security_group" "endpoints" {
  name        = "${var.name_prefix}-vpce-sg"
  description = "HTTPS from within the VPC to interface endpoints."
  vpc_id      = aws_vpc.this.id

  ingress {
    description = "HTTPS from inside the VPC"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }

  # No egress rule at all. Terraform's default when egress is omitted is no egress,
  # unlike the AWS console default of allow-all. An endpoint ENI does not initiate
  # connections; it only answers them.

  tags = merge(var.tags, { Name = "${var.name_prefix}-vpce-sg" })
}

# --- Security groups --------------------------------------------------------

resource "aws_security_group" "rds" {
  name        = "${var.name_prefix}-rds-sg"
  description = "Postgres from application security groups only."
  vpc_id      = aws_vpc.this.id

  tags = merge(var.tags, { Name = "${var.name_prefix}-rds-sg" })

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_security_group" "app" {
  name        = "${var.name_prefix}-app-sg"
  description = "Attached to anything that needs to reach the database."
  vpc_id      = aws_vpc.this.id

  tags = merge(var.tags, { Name = "${var.name_prefix}-app-sg" })

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_vpc_security_group_ingress_rule" "rds_from_app" {
  security_group_id = aws_security_group.rds.id
  description       = "Postgres from the app security group"

  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.app.id

  # Referencing a security group, not a CIDR. This is the difference between "the
  # database accepts connections from 10.0.0.0/16" (i.e. from anything that ends up
  # in the VPC, forever, including a future EC2 box someone launches to debug
  # something) and "the database accepts connections from things we deliberately
  # attached the app SG to". The second is an allowlist by identity; the first is
  # an allowlist by address, and addresses get reused.
}

# The RDS security group has NO egress rules, deliberately, and its absence is the
# security control — so it is documented here rather than left to be inferred.
#
# With no egress, the database cannot initiate an outbound connection to anything.
# A database that cannot dial out cannot exfiltrate to an attacker's endpoint even
# if an injection achieves code execution inside it. Postgres needs no egress to
# serve queries: connections are inbound, and responses travel back on the
# established connection, which stateful security groups already permit.
#
# Do not "fix" this by adding an allow-all egress rule to match the console's
# default. That default exists for convenience and is the single most common way a
# private database becomes an exfiltration path.

resource "aws_vpc_security_group_egress_rule" "app_to_rds" {
  security_group_id = aws_security_group.app.id
  description       = "Postgres to the database"

  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.rds.id
}

resource "aws_vpc_security_group_egress_rule" "app_https" {
  security_group_id = aws_security_group.app.id
  description       = "HTTPS to AWS endpoints (S3 gateway, interface endpoints)"

  from_port   = 443
  to_port     = 443
  ip_protocol = "tcp"
  cidr_ipv4   = var.vpc_cidr
  # Scoped to the VPC CIDR, not 0.0.0.0/0. With the endpoints above, everything the
  # app talks to has an address inside the VPC. Allowing 0.0.0.0/0:443 would let a
  # compromised component POST data anywhere on the internet, which is precisely the
  # egress path the no-NAT design removes — leaving it open in the SG would undo it.
}

# --- Flow logs --------------------------------------------------------------

resource "aws_flow_log" "this" {
  count = var.enable_flow_logs ? 1 : 0

  vpc_id               = aws_vpc.this.id
  traffic_type         = "ALL"
  log_destination_type = "s3"
  log_destination      = var.flow_logs_bucket_arn

  # ALL, not just REJECT. Rejects tell you what was blocked; accepts tell you what
  # was not — and for a regulator asking "prove nothing reached this database from
  # outside", the evidence is the absence of accepted flows, which you cannot show
  # if you only logged rejects.
  #
  # To S3 rather than CloudWatch Logs: flow logs are high-volume and nobody tails
  # them live. S3 + Athena is roughly an order of magnitude cheaper for data you
  # query occasionally during an investigation.

  tags = merge(var.tags, { Name = "${var.name_prefix}-flow-logs" })
}
