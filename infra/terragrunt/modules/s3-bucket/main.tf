# A private bucket for data that can be pulled again or rebuilt: public access blocked,
# HTTPS only, SSE-S3, incomplete uploads cleaned up, and optional expiry per prefix.

resource "aws_s3_bucket" "this" {
  #checkov:skip=CKV_AWS_21:Versioning isn't needed: this module is for data that can be pulled again or rebuilt
  #checkov:skip=CKV_AWS_18:Access logging would cost more than the data it protects; CloudTrail covers the account
  #checkov:skip=CKV_AWS_144:Cross-region replication isn't worth it for data that can be pulled again or rebuilt
  #checkov:skip=CKV_AWS_145:SSE-S3 is enough; a customer-managed KMS key adds cost and key management
  #checkov:skip=CKV2_AWS_62:Nothing reacts to new objects; whatever writes them runs the next step
  bucket = var.name

  # Everything here can be pulled again or rebuilt, so destroying the stack may delete it.
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "this" {
  bucket                  = aws_s3_bucket.this.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  bucket = aws_s3_bucket.this.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "this" {
  bucket = aws_s3_bucket.this.id

  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  dynamic "rule" {
    for_each = var.expire_after_days
    content {
      id     = "expire-${trimsuffix(rule.key, "/")}"
      status = "Enabled"
      filter {
        prefix = rule.key
      }
      expiration {
        days = rule.value
      }
    }
  }
}

data "aws_iam_policy_document" "tls_only" {
  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.this.arn, "${aws_s3_bucket.this.arn}/*"]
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
}

resource "aws_s3_bucket_policy" "this" {
  bucket = aws_s3_bucket.this.id
  policy = data.aws_iam_policy_document.tls_only.json

  depends_on = [aws_s3_bucket_public_access_block.this]
}
