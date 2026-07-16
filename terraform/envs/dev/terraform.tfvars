# dev
#
#   terraform init -backend-config=envs/dev/backend.hcl
#   terraform plan  -var-file=envs/dev/terraform.tfvars
#   terraform apply -var-file=envs/dev/terraform.tfvars
#
# dev and prod run IDENTICAL code. Everything that differs between them is in this
# file and its prod counterpart, so `diff envs/dev/terraform.tfvars
# envs/prod/terraform.tfvars` is a complete answer to "how do the environments
# differ?" — which is the question you ask at 03:00 when something reproduces in
# one and not the other.
#
# This file contains no secrets and is committed on purpose. It holds sizing and
# toggles; credentials come from Secrets Manager at apply time. A tfvars file that
# needs hiding is a tfvars file holding the wrong thing.

environment = "dev"
region      = "ap-south-1"
cost_center = "data-platform-dev"

# --- Cost -------------------------------------------------------------------
# Tighter than prod, deliberately. dev has no traffic, so any real spend here is a
# mistake — a runaway backfill or a recursive Lambda — and should be caught early
# rather than at the same ceiling a production workload legitimately reaches.
billing_alarm_thresholds_usd = [5, 10, 25]
alert_email                  = "" # set to your address; requires clicking the confirmation link

# --- Networking -------------------------------------------------------------
# No NAT gateway (~$32/mo) and no interface endpoints (~$28/mo for four). Nothing
# runs inside the VPC in dev: the validator is not VPC-attached and Spark runs in
# Databricks. Two AZs is the RDS minimum.
az_count                   = 2
enable_nat_gateway         = false
enable_interface_endpoints = false
enable_flow_logs           = false

# --- Storage ----------------------------------------------------------------
# Aggressive expiry. dev data regenerates in 232 seconds
# (python simulator/upi_generator.py), so retention buys nothing and costs money.
raw_transition_days               = 30
raw_expiration_days               = 30 # prod: 0 (never)
silver_transition_days            = 30
quarantine_expiration_days        = 14
noncurrent_version_retention_days = 7

# --- RDS --------------------------------------------------------------------
# Free-tier micro, single-AZ, minimal backups. Losing the dev database means
# rerunning a job.
rds_instance_class           = "db.t4g.micro"
rds_allocated_storage_gb     = 20
rds_max_allocated_storage_gb = 50
rds_multi_az                 = false
rds_backup_retention_days    = 1
rds_performance_insights     = false

# --- DynamoDB ---------------------------------------------------------------
dynamodb_billing_mode = "PAY_PER_REQUEST"
dynamodb_pitr         = false

# --- Lambda -----------------------------------------------------------------
# Low concurrency cap: dev has no throughput requirement, and the cap bounds the
# damage from an accidental full-dataset upload.
lambda_memory_mb            = 512
lambda_timeout_seconds      = 120
lambda_reserved_concurrency = 10

# --- Safety -----------------------------------------------------------------
# OFF in dev, and this is the whole point of having two environments: `terraform
# destroy` must actually work here. The s3 module derives force_destroy from
# environment != "prod", so dev buckets delete with objects still in them.
enable_deletion_protection = false
kms_deletion_window_days   = 7

# --- Observability ----------------------------------------------------------
log_retention_days = 7
log_level          = "DEBUG"
enable_xray        = false

# --- Databricks -------------------------------------------------------------
# Empty until a workspace exists. An empty trust list produces a role nobody can
# assume, which is the correct default — a trust policy should never have a
# convenient fallback.
spark_trusted_principals = []
