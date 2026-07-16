/*
  The four medallion buckets: raw, quarantine, silver, gold.

  Separate buckets rather than prefixes in one bucket. Prefixes are cheaper to
  set up and the IAM policy is the reason not to: a policy granting
  s3:GetObject on arn:.../raw/* and denying it on .../silver/* is one wildcard
  typo away from granting both, and the typo is invisible in review. Separate
  buckets make the boundary a resource ARN — a Lambda that can read the raw
  bucket cannot name the silver bucket at all.

  It also makes lifecycle rules honest: raw and silver have genuinely different
  economics, and per-prefix lifecycle in a shared bucket is a config nobody reads.
*/

locals {
  # force_destroy is the single most dangerous flag in this repo. It lets
  # `terraform destroy` delete a bucket containing objects — which is exactly what
  # you want for a dev environment you tear down nightly, and exactly what you must
  # never have in prod. Deriving it from the environment rather than exposing it as
  # a free variable means prod cannot opt in by editing a tfvars line.
  force_destroy = var.environment != "prod"

  buckets = {
    raw = {
      purpose         = "Landing zone. Immutable. Source fidelity including defects."
      transition_days = var.raw_transition_days
      expiration_days = var.raw_expiration_days
      versioning      = true
      object_lock     = var.environment == "prod"
    }
    quarantine = {
      purpose         = "Events the validator rejected, tagged with a reason."
      transition_days = 0
      expiration_days = var.quarantine_expiration_days
      versioning      = true
      object_lock     = false
    }
    silver = {
      purpose         = "Deduplicated, PII-tokenized, conformed. Rebuildable from raw."
      transition_days = var.silver_transition_days
      expiration_days = 0
      versioning      = false
      object_lock     = false
    }
    gold = {
      purpose         = "Risk aggregates and features. Small, hot, read constantly."
      transition_days = 0
      expiration_days = 0
      versioning      = false
      object_lock     = false
    }
  }
}

resource "aws_s3_bucket" "this" {
  for_each = local.buckets

  bucket        = "${var.name_prefix}-${each.key}"
  force_destroy = local.force_destroy

  tags = merge(var.tags, {
    Layer     = each.key
    Purpose   = each.value.purpose
    DataClass = each.key == "raw" || each.key == "quarantine" ? "pii" : "tokenized"
    # DataClass is not decoration. raw and quarantine hold un-tokenized VPAs and
    # phone numbers; silver and gold hold hashes. A tag-based access audit ("who
    # can reach anything classed pii?") is the cheapest form of the data-access
    # matrix in security/audit_evidence.md, and it stays correct as buckets are
    # added.
  })
}

# --- Encryption -------------------------------------------------------------

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id

  rule {
    apply_server_side_encryption_by_default {
      # KMS for the PII-bearing buckets, SSE-S3 for the rest.
      #
      # This is a cost/benefit split, not an oversight. KMS bills per API call, and
      # a Spark job reading 336 partitions makes a lot of calls — bucket keys cut
      # that but do not eliminate it. The buckets holding raw VPAs and phone numbers
      # get KMS because a customer-managed key is what makes "revoke access to this
      # data" a single key-policy change rather than an object-by-object hunt.
      # Silver and gold hold only hashes, where SSE-S3 is the honest level of
      # protection for the actual risk.
      sse_algorithm     = contains(["raw", "quarantine"], each.key) ? "aws:kms" : "AES256"
      kms_master_key_id = contains(["raw", "quarantine"], each.key) ? var.kms_key_arn : null
    }

    # Bucket keys cut KMS request costs by up to 99% by caching a data key per
    # bucket rather than calling KMS per object. Without this, KMS charges on a
    # 5M-object bucket become a real line item.
    bucket_key_enabled = contains(["raw", "quarantine"], each.key)
  }
}

# --- Public access: blocked, four ways --------------------------------------

resource "aws_s3_bucket_public_access_block" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
  # All four, on every bucket, always. These are not four ways of saying the same
  # thing: block_public_acls stops new public ACLs, ignore_public_acls neuters ones
  # that already exist, block_public_policy stops a public bucket policy, and
  # restrict_public_buckets stops cross-account access through one that slipped
  # past. Setting three of four is the configuration that produces a headline.
}

resource "aws_s3_bucket_ownership_controls" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id
  rule {
    object_ownership = "BucketOwnerEnforced"
    # Disables ACLs entirely. Every object is owned by the bucket owner and access
    # is governed by policy alone. ACLs are a second, older, parallel permission
    # system, and having two systems means an audit has to reconcile both.
  }
}

# --- Versioning -------------------------------------------------------------

resource "aws_s3_bucket_versioning" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id
  versioning_configuration {
    status = local.buckets[each.key].versioning ? "Enabled" : "Disabled"
  }

  # Versioning on raw and quarantine only, and that asymmetry is deliberate.
  #
  # Raw is the source of truth — an overwrite there is unrecoverable, and versions
  # are the undo. Quarantine holds the evidence that an event was rejected; losing
  # it loses the audit trail.
  #
  # Silver and gold are 100% derived and rebuildable from raw by rerunning the
  # jobs. Versioning them would pay storage to keep old copies of data that can be
  # regenerated deterministically, and — worse — every idempotent partition
  # overwrite would leave a version behind, so a nightly rerun would quietly
  # accumulate 365 copies a year of tables that are supposed to be replaced.
}

# --- Lifecycle --------------------------------------------------------------

resource "aws_s3_bucket_lifecycle_configuration" "this" {
  for_each = aws_s3_bucket.this

  bucket     = each.value.id
  depends_on = [aws_s3_bucket_versioning.this]

  rule {
    id     = "abort-incomplete-multipart"
    status = "Enabled"

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
    # Every bucket, no exceptions. A failed multipart upload leaves parts that are
    # billed as storage, are invisible in the console object list, and never expire
    # on their own. This is the most common source of "why is this empty bucket
    # costing money".
  }

  dynamic "rule" {
    for_each = local.buckets[each.key].transition_days > 0 ? [1] : []
    content {
      id     = "transition-to-ia"
      status = "Enabled"

      transition {
        days          = local.buckets[each.key].transition_days
        storage_class = "STANDARD_IA"
      }
      # IA, not Glacier, and not immediately. IA has a 30-day minimum billing
      # duration and a per-GB retrieval charge — transitioning objects younger than
      # that costs more than leaving them in Standard. Glacier adds retrieval
      # latency measured in hours, which is fine for compliance archives and wrong
      # for a raw layer that a backfill needs to re-read on demand.
    }
  }

  dynamic "rule" {
    for_each = local.buckets[each.key].expiration_days > 0 ? [1] : []
    content {
      id     = "expire"
      status = "Enabled"

      expiration {
        days = local.buckets[each.key].expiration_days
      }
    }
  }

  dynamic "rule" {
    for_each = local.buckets[each.key].versioning ? [1] : []
    content {
      id     = "expire-noncurrent-versions"
      status = "Enabled"

      noncurrent_version_expiration {
        noncurrent_days           = var.noncurrent_version_retention_days
        newer_noncurrent_versions = 3
      }
      # Without this, versioning is an unbounded storage bill: every overwrite
      # keeps the old bytes forever. Keeping the 3 most recent non-current versions
      # for 30 days covers "someone overwrote raw by mistake" without paying to
      # store every version of every object for the life of the account.
    }
  }
}

# --- Bucket policy: TLS required --------------------------------------------

data "aws_iam_policy_document" "enforce_tls" {
  for_each = aws_s3_bucket.this

  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]

    resources = [
      each.value.arn,
      "${each.value.arn}/*",
    ]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  # An explicit Deny, which overrides every Allow anywhere — including a
  # future IAM policy someone adds without thinking about transport. S3 accepts
  # plain HTTP by default, and "we use TLS" is a statement about client
  # configuration until it is a statement about bucket policy.

  dynamic "statement" {
    for_each = contains(["raw", "quarantine"], each.key) ? [1] : []
    content {
      sid     = "DenyUnencryptedObjectUploads"
      effect  = "Deny"
      actions = ["s3:PutObject"]

      resources = ["${each.value.arn}/*"]

      principals {
        type        = "*"
        identifiers = ["*"]
      }

      condition {
        test     = "StringNotEquals"
        variable = "s3:x-amz-server-side-encryption"
        values   = ["aws:kms"]
      }
      # Default encryption already encrypts anything written without a header. This
      # denies a writer that explicitly asks for something weaker — closing the gap
      # between "encrypted by default" and "cannot be written unencrypted".
    }
  }
}

resource "aws_s3_bucket_policy" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id
  policy = data.aws_iam_policy_document.enforce_tls[each.key].json

  depends_on = [aws_s3_bucket_public_access_block.this]
  # Ordering matters: applying a bucket policy before the public access block
  # exists opens a window — usually milliseconds, occasionally longer — where the
  # bucket is governed by a policy with a "*" principal and nothing blocking public
  # access. The dependency closes it.
}

# --- Event notification -----------------------------------------------------

resource "aws_s3_bucket_notification" "raw_to_validator" {
  count = var.validator_lambda_arn == null ? 0 : 1

  bucket = aws_s3_bucket.this["raw"].id

  lambda_function {
    lambda_function_arn = var.validator_lambda_arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "dt="
    filter_suffix       = ".json.gz"
  }

  # The filters are load-bearing, not tidiness. Without filter_suffix, any object
  # written to this bucket triggers the validator — including the _SUCCESS markers
  # and manifest files that tooling drops. Each of those is a failed invocation
  # and, at scale, a real bill for parsing nothing.
  #
  # The notification lives here rather than in the lambda module because S3 owns
  # it: putting it there creates a cycle (lambda needs the bucket ARN for its
  # policy, the bucket needs the function ARN for the trigger). Passing the ARN in
  # breaks it, and null makes the s3 module standalone-plannable.
}
