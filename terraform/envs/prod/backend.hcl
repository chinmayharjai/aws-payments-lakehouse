# terraform init -backend-config=envs/prod/backend.hcl
#
# A separate bucket from dev, not just a different key in the same one. A key
# prefix is one typo away from a dev apply writing prod's state; separate buckets
# make it an access-denied instead of an outage.

bucket         = "upi-lakehouse-tfstate-prod"
key            = "payments-lakehouse/prod/terraform.tfstate"
region         = "ap-south-1"
dynamodb_table = "upi-lakehouse-tfstate-lock-prod"
encrypt        = true
