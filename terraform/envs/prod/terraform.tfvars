# prod
#
#   terraform init -backend-config=envs/prod/backend.hcl
#   terraform plan  -var-file=envs/prod/terraform.tfvars
#   terraform apply -var-file=envs/prod/terraform.tfvars   # approval-gated in CI
#
# Identical code to dev. Every difference between the environments is the diff
# between this file and envs/dev/terraform.tfvars.
#
# The check blocks in main.tf enforce the non-negotiables here (deletion
# protection, backups, flow logs, no raw expiry) and CI treats them as blocking on
# the prod plan.

environment = "prod"
region      = "ap-south-1" # RBI data localisation: UPI payment data must be stored in India
cost_center = "data-platform-prod"

# --- Cost -------------------------------------------------------------------
# Higher ceiling than dev because prod legitimately spends. Still a ladder rather
# than one alarm at the limit: 50/100/200 shows the shape of a problem while there
# is time to act.
billing_alarm_thresholds_usd = [50, 100, 200]
alert_email                  = "" # set to a distribution list, not a person

# --- Networking -------------------------------------------------------------
# Three AZs so losing one leaves a quorum. Interface endpoints ON — they are what
# let anything in the VPC reach Secrets Manager and KMS with NO NAT gateway at
# all: cheaper than NAT and strictly more secure, since the traffic never has a
# route off AWS.
#
# NAT stays off. The database must have no route to the internet, and nothing else
# in the private subnets needs one.
az_count                   = 3
enable_nat_gateway         = false
enable_interface_endpoints = true
enable_flow_logs           = true # required by a check block

# --- Storage ----------------------------------------------------------------
# raw_expiration_days = 0: raw NEVER expires. It is the source of truth, and silver
# and gold are rebuilt from it — expiring raw would make the rebuild claim false.
# Enforced by a check block.
raw_transition_days               = 30
raw_expiration_days               = 0
silver_transition_days            = 90
quarantine_expiration_days        = 90 # evidence retention vs holding rejected PII
noncurrent_version_retention_days = 30

# --- RDS --------------------------------------------------------------------
# Multi-AZ doubles the cost and is the difference between a failover and an
# outage. 35 days is the RDS maximum for point-in-time recovery.
rds_instance_class           = "db.t4g.small"
rds_allocated_storage_gb     = 100
rds_max_allocated_storage_gb = 500
rds_multi_az                 = true
rds_backup_retention_days    = 35
rds_performance_insights     = true

# --- DynamoDB ---------------------------------------------------------------
# On-demand even in prod: UPI traffic swings ~4x between the 04:00 trough and the
# 20:00 peak, so provisioned means paying for peak all day or throttling at peak.
dynamodb_billing_mode = "PAY_PER_REQUEST"
dynamodb_pitr         = true

# --- Lambda -----------------------------------------------------------------
# More memory than dev because on Lambda memory also allocates CPU — 1024MB
# usually costs the same GB-seconds as 512MB while halving wall-clock, so fewer
# concurrent executions are needed to keep up.
lambda_memory_mb            = 1024
lambda_timeout_seconds      = 180
lambda_reserved_concurrency = 100

# --- Safety -----------------------------------------------------------------
# Both required by check blocks. deletion_protection is what stops `terraform
# destroy` against the wrong workspace from deleting the payments database.
enable_deletion_protection = true
kms_deletion_window_days   = 30

# --- Observability ----------------------------------------------------------
log_retention_days = 90
log_level          = "INFO" # DEBUG in prod logs event bodies containing raw VPAs
enable_xray        = true

# --- Databricks -------------------------------------------------------------
# Fill in from the workspace's cross-account config. spark_external_id must come
# from TF_VAR_spark_external_id, never this file — it is a shared secret.
spark_trusted_principals = []
# permissions_boundary_arn = "arn:aws:iam::<account>:policy/DataPlatformBoundary"
