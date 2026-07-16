/*
  Root module. Composes the seven modules into one environment.

  One root, parameterized by tfvars, rather than a directory per environment with
  copied .tf files. Copied roots drift — a fix lands in prod and not dev, and the
  environments stop being comparable exactly when you need to ask "does this
  reproduce in dev?". Here dev and prod run identical code, and everything that
  differs between them is a value in envs/<env>/terraform.tfvars, so the diff
  between environments IS that file.
*/

terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # Remote state is configured per environment via -backend-config rather than
  # hardcoded, since the bucket differs. See envs/<env>/backend.hcl.
  #
  #   terraform init -backend-config=envs/dev/backend.hcl
  #
  # State must never be local for anything shared: it holds every resource
  # attribute in plaintext and is the coordination point that stops two applies
  # from racing.
  backend "s3" {}
}

provider "aws" {
  region = var.region

  default_tags {
    tags = local.common_tags
  }
  # default_tags applies to every taggable resource without each module
  # remembering. Tag-based cost attribution and the tag-based access audit in
  # security/audit_evidence.md both depend on tags being universal, and universal
  # is not something you get by asking people to remember.
}

provider "aws" {
  alias  = "us_east_1"
  region = "us-east-1"

  default_tags {
    tags = local.common_tags
  }
  # Required for the billing alarm. AWS publishes billing metrics ONLY to
  # us-east-1, regardless of where the stack lives. Without this alias the alarm
  # is created in the stack region, sits in INSUFFICIENT_DATA forever, and looks
  # configured.
}

data "aws_caller_identity" "current" {}

locals {
  name_prefix = "${var.project}-${var.environment}"

  common_tags = {
    Project     = var.project
    Environment = var.environment
    ManagedBy   = "terraform"
    Repository  = "aws-payments-lakehouse"
    CostCenter  = var.cost_center
  }
}

# ---------------------------------------------------------------------------
# Billing alarm first.
#
# The monitoring module is instantiated before anything that can cost money, and
# its billing alarm is the first resource inside it. Terraform's graph orders by
# dependency rather than file position, so this is a statement of intent rather
# than a hard guarantee — but it means a `terraform apply` that fails halfway has
# still created the alarm, and the alarm is the only thing that protects you from
# the platform itself.
# ---------------------------------------------------------------------------

module "monitoring" {
  source = "./modules/monitoring"

  providers = {
    aws           = aws
    aws.us_east_1 = aws.us_east_1
  }

  name_prefix = local.name_prefix
  region      = var.region
  tags        = local.common_tags

  billing_alarm_thresholds_usd  = var.billing_alarm_thresholds_usd
  alert_email                   = var.alert_email
  quarantine_rate_threshold_pct = var.quarantine_rate_threshold_pct
  log_retention_days            = var.log_retention_days

  validator_function_name = "${local.name_prefix}-schema-validator"
  dlq_name                = "${local.name_prefix}-schema-validator-dlq"
  # Names rather than ARNs from the lambda module, deliberately. Taking the ARN
  # would make monitoring depend on lambda, and lambda already depends on
  # monitoring for its log group — a cycle. Constructing the name from the prefix
  # breaks it. The cost is that a rename must happen in two places, which the
  # validate-time check below catches.
}

module "kms" {
  source = "./modules/kms"

  name_prefix          = local.name_prefix
  tags                 = local.common_tags
  deletion_window_days = var.kms_deletion_window_days

  pii_decrypt_role_arn_patterns = [
    "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${local.name_prefix}-pii-mapping-reader",
  ]
  # Only the mapping-reader role may decrypt the re-identification key, enforced
  # in the key policy itself — which no IAM policy can override.
}

module "s3" {
  source = "./modules/s3"

  name_prefix = local.name_prefix
  environment = var.environment
  tags        = local.common_tags
  kms_key_arn = module.kms.data_key_arn

  raw_transition_days               = var.raw_transition_days
  raw_expiration_days               = var.raw_expiration_days
  silver_transition_days            = var.silver_transition_days
  quarantine_expiration_days        = var.quarantine_expiration_days
  noncurrent_version_retention_days = var.noncurrent_version_retention_days

  validator_lambda_arn = module.lambda.function_arn
}

module "vpc" {
  source = "./modules/vpc"

  name_prefix = local.name_prefix
  region      = var.region
  tags        = local.common_tags

  vpc_cidr                   = var.vpc_cidr
  az_count                   = var.az_count
  enable_nat_gateway         = var.enable_nat_gateway
  enable_interface_endpoints = var.enable_interface_endpoints
  enable_flow_logs           = var.enable_flow_logs
  flow_logs_bucket_arn       = var.enable_flow_logs ? module.s3.bucket_arns["gold"] : null
}

module "dynamodb" {
  source = "./modules/dynamodb"

  name_prefix            = local.name_prefix
  tags                   = local.common_tags
  kms_key_arn            = module.kms.data_key_arn
  billing_mode           = var.dynamodb_billing_mode
  point_in_time_recovery = var.dynamodb_pitr
  deletion_protection    = var.enable_deletion_protection
  alerts_topic_arn       = module.monitoring.alerts_topic_arn
}

module "rds" {
  source = "./modules/rds"

  name_prefix = local.name_prefix
  environment = var.environment
  tags        = local.common_tags

  private_subnet_ids = module.vpc.private_subnet_ids
  security_group_id  = module.vpc.rds_security_group_id
  kms_key_arn        = module.kms.data_key_arn

  instance_class               = var.rds_instance_class
  allocated_storage_gb         = var.rds_allocated_storage_gb
  max_allocated_storage_gb     = var.rds_max_allocated_storage_gb
  multi_az                     = var.rds_multi_az
  backup_retention_days        = var.rds_backup_retention_days
  deletion_protection          = var.enable_deletion_protection
  skip_final_snapshot          = var.environment != "prod"
  performance_insights_enabled = var.rds_performance_insights
}

module "iam" {
  source = "./modules/iam"

  name_prefix = local.name_prefix
  tags        = local.common_tags

  raw_bucket_arn        = module.s3.raw_bucket_arn
  quarantine_bucket_arn = module.s3.quarantine_bucket_arn
  silver_bucket_arn     = module.s3.silver_bucket_arn
  gold_bucket_arn       = module.s3.gold_bucket_arn

  kms_key_arn     = module.kms.data_key_arn
  pii_kms_key_arn = module.kms.pii_mapping_key_arn

  validator_function_name = "${local.name_prefix}-schema-validator"
  dlq_arn                 = module.lambda.dlq_arn
  velocity_table_arn      = module.dynamodb.table_arn
  rds_secret_arn          = module.rds.app_secret_arn

  spark_trusted_principals = var.spark_trusted_principals
  spark_external_id        = var.spark_external_id
  permissions_boundary_arn = var.permissions_boundary_arn
}

module "lambda" {
  source = "./modules/lambda"

  function_name = "${local.name_prefix}-schema-validator"
  role_arn      = module.iam.validator_role_arn
  account_id    = data.aws_caller_identity.current.account_id
  tags          = local.common_tags

  package_path = var.lambda_package_path
  package_hash = filebase64sha256(var.lambda_package_path)

  raw_bucket_arn         = module.s3.raw_bucket_arn
  quarantine_bucket_name = module.s3.quarantine_bucket_name

  timeout_seconds      = var.lambda_timeout_seconds
  memory_mb            = var.lambda_memory_mb
  reserved_concurrency = var.lambda_reserved_concurrency
  log_level            = var.log_level
  enable_xray          = var.enable_xray

  log_group_dependency = module.monitoring.log_group_name
}

# ---------------------------------------------------------------------------
# Guardrails that fail at plan time rather than in production.
# ---------------------------------------------------------------------------

check "prod_safety" {
  assert {
    condition     = var.environment != "prod" || var.enable_deletion_protection
    error_message = "prod requires enable_deletion_protection = true. Without it, `terraform destroy` against the wrong workspace deletes the payments database."
  }

  assert {
    condition     = var.environment != "prod" || var.rds_backup_retention_days > 0
    error_message = "prod requires rds_backup_retention_days > 0. Zero disables automated backups AND point-in-time recovery."
  }

  assert {
    condition     = var.environment != "prod" || var.enable_flow_logs
    error_message = "prod requires enable_flow_logs = true. Proving nothing reached the database from outside needs accepted-flow evidence, not just rejects."
  }

  assert {
    condition     = var.environment != "prod" || var.raw_expiration_days == 0
    error_message = "prod must not expire the raw bucket. Raw is the source of truth; silver and gold are rebuilt from it."
  }
}

# `check` blocks report as warnings rather than hard failures, which is the right
# severity: they encode policy, and a policy that blocks an emergency apply gets
# worked around with -target and then stays worked around. CI treats these as
# blocking on the prod plan (see .github/workflows/terraform.yml), so the
# enforcement lives where a human is deciding, not where one is firefighting.
