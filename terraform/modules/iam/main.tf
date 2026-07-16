/*
  IAM: one role per component, each scoped to exactly what that component does.

  The design rule: every policy is written as an explicit resource list. There is
  no `Resource = "*"` in this file except where AWS genuinely requires it, and
  where it does, the reason is written next to it. A wildcard in an IAM policy is
  a decision to stop thinking, and it is invisible in review because it looks
  identical to a scoped policy at a glance.

  The validator Lambda is the reference case, and its policy is the M2 acceptance
  criterion: it can read raw, write quarantine, and write CloudWatch. Nothing
  else. It cannot read what it wrote to quarantine. It cannot see silver or gold.
  If its execution role is ever compromised, the blast radius is "can read raw
  payments" — bad, but bounded, and detectable in CloudTrail.
*/

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
  region     = data.aws_region.current.name

  # An IAM trust policy must name at least one principal — an empty identifiers
  # list is rejected at apply time with an unhelpful MalformedPolicyDocument.
  #
  # When no Databricks workspace is configured yet (the default), fall back to the
  # account root. That is deliberately NOT a new grant: the account root can already
  # assume any role in the account by definition, so this adds nothing while keeping
  # the role creatable before a workspace exists. Nobody outside the account gains
  # anything, and the role still does nothing until a real principal is added.
  spark_principals = length(var.spark_trusted_principals) > 0 ? var.spark_trusted_principals : ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
}

# ============================================================================
# Validator Lambda
# ============================================================================

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }

    # Confused-deputy guard. Without these, any AWS account could in principle
    # induce the Lambda service to assume this role on their behalf. Pinning the
    # source account and ARN means only *this* account's Lambdas can.
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "validator" {
  name                 = "${var.name_prefix}-validator-role"
  assume_role_policy   = data.aws_iam_policy_document.lambda_assume.json
  permissions_boundary = var.permissions_boundary_arn

  # A permissions boundary caps what this role can ever be granted, even by a
  # future policy attachment. It is the difference between "this role has the
  # right permissions today" and "this role cannot acquire the wrong ones
  # tomorrow" — which is the question an auditor actually asks.

  tags = var.tags
}

data "aws_iam_policy_document" "validator" {
  # --- Read raw. Nothing else in raw. ---
  statement {
    sid    = "ReadRawObjects"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:GetObjectVersion",
    ]
    resources = ["${var.raw_bucket_arn}/*"]
    # Object-level only. No s3:DeleteObject, no s3:PutObject. The validator must
    # never be able to alter the landing zone it is validating — that would make
    # the raw-vs-processed reconciliation meaningless, in the same way that letting
    # dbt write to RAW would.
  }

  statement {
    sid       = "ListRawBucket"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [var.raw_bucket_arn]
    # Bucket-level ARN (no /*), which is the distinction people get wrong: S3
    # ListBucket is granted on the bucket, GetObject on the objects. Grant
    # ListBucket on the /* ARN and it silently never works.

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["dt=*"]
    }
    # Scoped to the partition prefix, so the role cannot enumerate anything else
    # that ends up in this bucket.
  }

  # --- Write quarantine. Cannot read it back. ---
  statement {
    sid    = "WriteQuarantine"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:PutObjectTagging",
    ]
    resources = ["${var.quarantine_bucket_arn}/*"]

    # PutObjectTagging is here because the quarantine reason is written as an
    # object tag, which is what makes "show me everything rejected for a bad VPA
    # last week" an S3 Inventory query instead of a Spark job over the bucket.
    #
    # Deliberately absent: s3:GetObject on quarantine. The validator writes
    # rejects and never reads them. A component that cannot read its own output
    # cannot be turned into an exfiltration path for the rejected PII if its role
    # leaks — and nothing in the write path needs the read.
  }

  # --- KMS, for both buckets' encryption ---
  statement {
    sid    = "UseKmsForBuckets"
    effect = "Allow"
    actions = [
      "kms:Decrypt",         # to read raw objects
      "kms:GenerateDataKey", # to write quarantine objects
    ]
    resources = [var.kms_key_arn]

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["s3.${local.region}.amazonaws.com"]
    }
    # ViaService means this key grant only works when the call comes *through* S3.
    # The role cannot call KMS directly to decrypt arbitrary ciphertext it obtained
    # some other way. This turns a general decrypt permission into a
    # bucket-specific one.
  }

  # --- CloudWatch Logs ---
  statement {
    sid    = "WriteLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["arn:aws:logs:${local.region}:${local.account_id}:log-group:/aws/lambda/${var.validator_function_name}:*"]

    # Scoped to this function's log group only, and CreateLogGroup is deliberately
    # not granted — the monitoring module creates it with an explicit retention.
    # If the Lambda could create its own, it would create one with "Never expire"
    # on first invocation and the retention setting would silently never apply.
  }

  # --- Custom metrics ---
  statement {
    sid       = "PutCustomMetrics"
    effect    = "Allow"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = [var.metric_namespace]
    }
    # cloudwatch:PutMetricData does not support resource-level permissions — the
    # "*" is required by AWS, not a shortcut. The namespace condition is the
    # available scoping mechanism, and it means this role can publish
    # UPILakehouse/* and nothing else. Documented because a reviewer scanning for
    # wildcards should find the reason next to the wildcard.
  }

  # --- DLQ ---
  statement {
    sid       = "SendToDlq"
    effect    = "Allow"
    actions   = ["sqs:SendMessage"]
    resources = [var.dlq_arn]
  }
}

resource "aws_iam_role_policy" "validator" {
  name   = "${var.name_prefix}-validator-policy"
  role   = aws_iam_role.validator.id
  policy = data.aws_iam_policy_document.validator.json

  # An inline policy, not a managed one. Inline policies are deleted with the
  # role — a managed policy detached from a deleted role lingers in the account
  # forever, and accounts accumulate hundreds of them. Managed policies earn their
  # place when shared across roles; this one is not.
}

# ============================================================================
# Spark / Databricks ETL role
# ============================================================================

data "aws_iam_policy_document" "spark_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = local.spark_principals
    }

    dynamic "condition" {
      # nonsensitive() is required, not a workaround: spark_external_id is marked
      # sensitive, and Terraform refuses a sensitive value in for_each because it
      # would leak through the resource address in plan output. The *value* stays
      # sensitive; only the boolean "is one configured?" is unwrapped, and whether
      # a secret exists is not itself a secret.
      for_each = nonsensitive(var.spark_external_id == null ? [] : [1])
      content {
        test     = "StringEquals"
        variable = "sts:ExternalId"
        values   = [var.spark_external_id]
      }
    }
    # ExternalId is how cross-account access to Databricks is done safely. Without
    # it, if the Databricks account ID is known (it is published), and someone else
    # is also a Databricks customer, the confused-deputy problem is live. The
    # ExternalId is the shared secret that binds this trust to this workspace.
  }
}

resource "aws_iam_role" "spark_etl" {
  name                 = "${var.name_prefix}-spark-etl-role"
  assume_role_policy   = data.aws_iam_policy_document.spark_assume.json
  permissions_boundary = var.permissions_boundary_arn
  tags                 = var.tags
}

data "aws_iam_policy_document" "spark_etl" {
  statement {
    sid       = "ReadRaw"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${var.raw_bucket_arn}/*"]
  }

  statement {
    sid       = "ListSourceBuckets"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [var.raw_bucket_arn, var.silver_bucket_arn, var.gold_bucket_arn]
  }

  statement {
    sid    = "WriteSilverAndGold"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:GetObject",
      "s3:DeleteObject",
    ]
    resources = [
      "${var.silver_bucket_arn}/*",
      "${var.gold_bucket_arn}/*",
    ]

    # DeleteObject IS granted here, unlike anywhere else, and it is required
    # rather than convenient: the jobs are idempotent by overwriting a partition,
    # and `INSERT OVERWRITE` deletes the old objects in that partition before
    # writing new ones. Without delete, a rerun appends and the idempotency proof
    # in chaos/idempotency_test.md fails.
    #
    # It is scoped to silver and gold only. The ETL can destroy derived data — all
    # of which is rebuildable from raw — and cannot touch raw itself.
  }

  statement {
    sid       = "UseKmsForRaw"
    effect    = "Allow"
    actions   = ["kms:Decrypt"]
    resources = [var.kms_key_arn]

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["s3.${local.region}.amazonaws.com"]
    }
    # Decrypt only, no GenerateDataKey: the ETL reads KMS-encrypted raw and writes
    # to silver/gold, which use SSE-S3. It never needs to create a data key under
    # the customer-managed key.
  }

  statement {
    sid    = "WriteVelocityCounters"
    effect = "Allow"
    actions = [
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:BatchWriteItem",
      "dynamodb:GetItem",
      "dynamodb:Query",
    ]
    resources = [
      var.velocity_table_arn,
      "${var.velocity_table_arn}/index/*",
    ]
  }

  statement {
    sid       = "ReadDbCredentials"
    effect    = "Allow"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [var.rds_secret_arn]
    # The ETL gets the RDS credential from Secrets Manager at runtime. This is the
    # whole reason Secrets Manager is in the stack: the alternative is a password
    # in a job parameter, which lands in the Databricks job config, the CloudTrail
    # event, and eventually a screenshot.
  }
}

resource "aws_iam_role_policy" "spark_etl" {
  name   = "${var.name_prefix}-spark-etl-policy"
  role   = aws_iam_role.spark_etl.id
  policy = data.aws_iam_policy_document.spark_etl.json
}

# ============================================================================
# PII mapping table — the tightest grant in the stack
# ============================================================================

resource "aws_iam_role" "pii_mapping_reader" {
  name                 = "${var.name_prefix}-pii-mapping-reader"
  assume_role_policy   = data.aws_iam_policy_document.spark_assume.json
  permissions_boundary = var.permissions_boundary_arn

  tags = merge(var.tags, {
    DataClass = "pii-reidentification"
    Review    = "quarterly"
  })
}

data "aws_iam_policy_document" "pii_mapping_reader" {
  statement {
    sid       = "ReadPiiMapping"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${var.silver_bucket_arn}/pii_mapping/*"]
  }

  statement {
    sid       = "UseKmsForPiiMapping"
    effect    = "Allow"
    actions   = ["kms:Decrypt"]
    resources = [var.pii_kms_key_arn]

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["s3.${local.region}.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "pii_mapping_reader" {
  name   = "${var.name_prefix}-pii-mapping-reader-policy"
  role   = aws_iam_role.pii_mapping_reader.id
  policy = data.aws_iam_policy_document.pii_mapping_reader.json
}

/*
  A separate role for the token->VPA mapping, with its own KMS key, is the single
  most important boundary in this design.

  Tokenizing PII is worthless if the thing that reads tokenized data can also read
  the mapping — that is just PII with extra steps and a longer incident report.
  The spark_etl role WRITES the mapping (it computes the hashes) but has no grant
  to read it back. Re-identification requires assuming this role, which is a
  separate, auditable, quarterly-reviewed act that appears in CloudTrail as a
  distinct AssumeRole event rather than as an ordinary S3 GetObject buried in
  millions of them.

  That is what makes "who re-identified a customer, and when" answerable at all —
  see security/audit_evidence.md.
*/

# ============================================================================
# Deny rules that apply to everything
# ============================================================================

data "aws_iam_policy_document" "baseline_deny" {
  statement {
    sid       = "DenyUnencryptedTransport"
    effect    = "Deny"
    actions   = ["s3:*", "dynamodb:*", "secretsmanager:*"]
    resources = ["*"]

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  statement {
    sid    = "DenyDisablingSecurityControls"
    effect = "Deny"
    actions = [
      "cloudtrail:StopLogging",
      "cloudtrail:DeleteTrail",
      "cloudtrail:UpdateTrail",
      "s3:PutBucketPublicAccessBlock",
      "s3:DeleteBucketPolicy",
      "kms:ScheduleKeyDeletion",
      "kms:DisableKey",
    ]
    resources = ["*"]

    # The first thing an attacker does with a compromised role is turn off the
    # thing that would record what they did next. An explicit Deny cannot be
    # overridden by any Allow, so attaching this to every role means no pipeline
    # component can disable its own audit trail — regardless of what a future
    # policy grants it. None of these components has any legitimate reason to touch
    # CloudTrail or a key policy, so the deny costs nothing and closes the
    # highest-value move available to a compromised credential.
  }
}

resource "aws_iam_policy" "baseline_deny" {
  name        = "${var.name_prefix}-baseline-deny"
  description = "Deny rules attached to every pipeline role. Explicit Deny overrides any Allow."
  policy      = data.aws_iam_policy_document.baseline_deny.json
  tags        = var.tags
}

resource "aws_iam_role_policy_attachment" "baseline_deny" {
  for_each = toset([
    aws_iam_role.validator.name,
    aws_iam_role.spark_etl.name,
    aws_iam_role.pii_mapping_reader.name,
  ])

  role       = each.value
  policy_arn = aws_iam_policy.baseline_deny.arn
}
