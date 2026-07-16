terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
      # The us_east_1 alias is required, not optional. Billing metrics exist only
      # in us-east-1, so the root module must pass a provider aliased to that
      # region regardless of where the rest of the stack runs. Declaring it here
      # makes forgetting it a plan-time error rather than an alarm that sits in
      # INSUFFICIENT_DATA forever.
      configuration_aliases = [aws.us_east_1]
    }
  }
}
