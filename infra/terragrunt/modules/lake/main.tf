# Where every pipeline's data lives: one bucket, a Glue database per layer, and the Athena
# workgroup every query runs in.
#
#   raw/<pipeline>/...       what ingest writes: the API's rows as JSON lines
#   tables/<layer>/...       the dbt models' tables (bronze, silver, gold)
#   athena-results/          query results, kept a week
#
# The raw tables come with each pipeline (their columns follow its API spec); dbt creates
# and replaces the model tables. Terraform owns everything around them.

data "aws_caller_identity" "current" {}

locals {
  bucket_name     = "${var.name}-lake-${data.aws_caller_identity.current.account_id}"
  database_prefix = replace(var.name, "-", "_")
  layers = {
    raw    = { prefix = "raw", description = "Rows as the API returned them, one table per feed." }
    bronze = { prefix = "tables/bronze", description = "Raw rows with proper types and names, one row per source row." }
    silver = { prefix = "tables/silver", description = "Cleaned, deduplicated and joined." }
    gold   = { prefix = "tables/gold", description = "Metrics and the tables dashboards read." }
  }
}

# --------------------------------------------------------------------------------------
# Bucket
# --------------------------------------------------------------------------------------

resource "aws_s3_bucket" "lake" {
  #checkov:skip=CKV_AWS_21:Versioning isn't needed: raw data can be pulled again from the API, and tables rebuilt from it
  #checkov:skip=CKV_AWS_18:Access logging would cost more than the data it protects; CloudTrail covers the account
  #checkov:skip=CKV_AWS_144:Cross-region replication isn't worth it for data that can be pulled again
  #checkov:skip=CKV_AWS_145:SSE-S3 is enough; a customer-managed KMS key adds cost and key management
  #checkov:skip=CKV2_AWS_62:Nothing reacts to new objects; Airflow runs each step after the one before
  bucket = local.bucket_name

  # Everything here can be pulled again or rebuilt, so destroying the stack may delete it.
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  rule {
    id     = "expire-query-results"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 7
    }
  }
}

data "aws_iam_policy_document" "tls_only" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.lake.arn,
      "${aws_s3_bucket.lake.arn}/*",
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
}

resource "aws_s3_bucket_policy" "lake" {
  bucket = aws_s3_bucket.lake.id
  policy = data.aws_iam_policy_document.tls_only.json

  depends_on = [aws_s3_bucket_public_access_block.lake]
}

# --------------------------------------------------------------------------------------
# Glue databases, one per layer
# --------------------------------------------------------------------------------------

resource "aws_glue_catalog_database" "layer" {
  for_each = local.layers

  name         = "${local.database_prefix}_${each.key}"
  description  = "${each.value.description} Managed by ${var.name}."
  location_uri = "s3://${aws_s3_bucket.lake.id}/${each.value.prefix}/"
}

# --------------------------------------------------------------------------------------
# Athena workgroup: where results go, and a cap on what one query may scan
# --------------------------------------------------------------------------------------

resource "aws_athena_workgroup" "this" {
  name          = var.name
  description   = "dbt and ad-hoc queries for ${var.name}"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    # A runaway query stops here instead of scanning (and billing) more.
    bytes_scanned_cutoff_per_query = var.max_bytes_scanned_per_query

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.id}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
