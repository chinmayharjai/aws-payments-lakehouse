# terraform init -backend-config=envs/dev/backend.hcl
#
# Remote state, not local. State holds every resource attribute in plaintext and
# is the lock that stops two applies racing — neither of which works on a laptop.
#
# The bucket and lock table are chicken-and-egg: they must exist before the first
# init. Create them once, by hand or in a separate bootstrap stack, and never
# manage them from this stack — a stack that manages its own state backend cannot
# be destroyed without destroying its own state first.

bucket         = "upi-lakehouse-tfstate-dev"
key            = "payments-lakehouse/dev/terraform.tfstate"
region         = "ap-south-1"
dynamodb_table = "upi-lakehouse-tfstate-lock"
encrypt        = true
