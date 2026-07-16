/*
  Two customer-managed keys, and the separation is the point.

    data_key  encrypts raw + quarantine (un-tokenized VPAs and phone numbers)
    pii_key   encrypts the token -> VPA mapping table

  If both used one key, then anything able to decrypt raw could decrypt the
  mapping, and the tokenization boundary would exist only in IAM policy. Two keys
  means re-identification requires a key grant that can be revoked independently,
  without breaking the pipeline that reads raw. It is the difference between a
  boundary and a convention.
*/

data "aws_caller_identity" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
}

data "aws_iam_policy_document" "data_key" {
  statement {
    sid       = "AccountRootAdministration"
    effect    = "Allow"
    actions   = ["kms:*"]
    resources = ["*"]

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${local.account_id}:root"]
    }
    # Without a root statement, a key can become permanently unmanageable — there
    # is no break-glass, and AWS Support is the only recovery. This is the one
    # wildcard in a key policy that is correct.
  }

  statement {
    sid       = "AllowServiceUse"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
    resources = ["*"]

    principals {
      type        = "Service"
      identifiers = ["s3.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_kms_key" "data" {
  description             = "${var.name_prefix}: raw and quarantine buckets (un-tokenized PII)"
  enable_key_rotation     = true
  deletion_window_in_days = var.deletion_window_days
  policy                  = data.aws_iam_policy_document.data_key.json

  tags = merge(var.tags, { DataClass = "pii" })
}

resource "aws_kms_alias" "data" {
  name          = "alias/${var.name_prefix}-data"
  target_key_id = aws_kms_key.data.key_id
  # An alias, because key IDs are opaque and a key rotation or replacement should
  # not require editing every consumer. Everything references the alias.
}

data "aws_iam_policy_document" "pii_key" {
  statement {
    sid       = "AccountRootAdministration"
    effect    = "Allow"
    actions   = ["kms:*"]
    resources = ["*"]

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${local.account_id}:root"]
    }
  }

  statement {
    sid       = "AllowS3Use"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
    resources = ["*"]

    principals {
      type        = "Service"
      identifiers = ["s3.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }

  statement {
    sid       = "DenyDecryptOutsideApprovedRoles"
    effect    = "Deny"
    actions   = ["kms:Decrypt"]
    resources = ["*"]

    principals {
      type        = "AWS"
      identifiers = ["*"]
    }

    condition {
      test     = "ArnNotLike"
      variable = "aws:PrincipalArn"
      values = concat(
        ["arn:aws:iam::${local.account_id}:root"],
        var.pii_decrypt_role_arn_patterns,
      )
    }

    # The control that makes tokenization real.
    #
    # An explicit Deny in the *key policy* cannot be overridden by any IAM policy,
    # so even a principal granted kms:Decrypt:* through an over-broad IAM policy
    # (or an AdministratorAccess attachment someone adds in a hurry) still cannot
    # decrypt the mapping unless its ARN matches this allowlist.
    #
    # This is the difference between "only the mapping-reader role is supposed to
    # re-identify" and "only the mapping-reader role CAN". IAM alone gives the
    # first; the key policy gives the second.
  }
}

resource "aws_kms_key" "pii_mapping" {
  description             = "${var.name_prefix}: token -> VPA mapping. Re-identification key."
  enable_key_rotation     = true
  deletion_window_in_days = var.deletion_window_days
  policy                  = data.aws_iam_policy_document.pii_key.json

  tags = merge(var.tags, {
    DataClass = "pii-reidentification"
    Review    = "quarterly"
  })
}

resource "aws_kms_alias" "pii_mapping" {
  name          = "alias/${var.name_prefix}-pii-mapping"
  target_key_id = aws_kms_key.pii_mapping.key_id
}
