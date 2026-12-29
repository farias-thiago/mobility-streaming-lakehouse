# The AWS side of the lakehouse: the same Iceberg tables, on S3 with the Glue catalog, queried by Athena.
# Flink keeps running locally (docker compose) and writes here when the jobs use flink/sql/00_catalog_aws.sql.
# Cheap by design: no MSK, no EMR, no always-on compute; Athena has a per-query scan limit and the account a budget.

terraform {
  required_version = ">= 1.9"
  required_providers {
    aws   = { source = "hashicorp/aws", version = "~> 6.75" }
    local = { source = "hashicorp/local", version = "~> 2.5" }
  }
  # local state, git-ignored: a portfolio stack with one operator
}

provider "aws" {
  region  = var.region
  profile = var.aws_profile
  default_tags {
    tags = { project = "mobility-streaming-lakehouse", managed_by = "terraform" }
  }
}

data "aws_caller_identity" "me" {}

locals {
  name   = "mobility-lakehouse"
  bucket = "${local.name}-${data.aws_caller_identity.me.account_id}-${var.region}"
}

# ---------- storage ----------

resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket
  force_destroy = true # a demo stack: `terraform destroy` removes the data too
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule { object_ownership = "BucketOwnerEnforced" }
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "old-versions-and-uploads"
    status = "Enabled"
    filter {}
    # Iceberg rewrites files on compaction and snapshot expiry: keep replaced versions a week, not forever
    noncurrent_version_expiration { noncurrent_days = 7 }
    abort_incomplete_multipart_upload { days_after_initiation = 1 }
  }
  rule {
    id     = "athena-results"
    status = "Enabled"
    filter { prefix = "athena-results/" }
    expiration { days = 7 }
  }
}

# ---------- catalog and query ----------

resource "aws_glue_catalog_database" "lake" {
  for_each     = toset(["bronze", "silver", "gold", "ops"])
  name         = each.key # the same names as the local catalog, so the job SQL runs unchanged on either
  description  = "Iceberg ${each.key} tables of the mobility streaming lakehouse"
  location_uri = "s3://${aws_s3_bucket.lake.bucket}/warehouse/${each.key}"
}

resource "aws_athena_workgroup" "lake" {
  name          = local.name
  force_destroy = true
  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_scan_limit_bytes
    engine_version { selected_engine_version = "Athena engine version 3" }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
      encryption_configuration { encryption_option = "SSE_S3" }
    }
  }
}

# ---------- the identity the local Flink and Trino use ----------
# Root credentials cannot assume a role, so the local engines get their own user, allowed this bucket, these Glue
# databases and this workgroup only. Its key lives in local state and terraform/runner.env (both git-ignored) and
# is deleted by `terraform destroy`.

resource "aws_iam_user" "runner" {
  name = "${local.name}-runner"
}

resource "aws_iam_access_key" "runner" {
  user = aws_iam_user.runner.name
}

data "aws_iam_policy_document" "runner" {
  statement {
    sid       = "ListTheBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    sid = "ReadWriteObjects"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload",
    "s3:ListMultipartUploadParts"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    sid = "IcebergTablesInGlue"
    actions = ["glue:GetCatalog", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
      "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable", "glue:GetPartitions",
    "glue:BatchGetPartition"]
    resources = concat(
      ["arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:catalog"],
      [for db in aws_glue_catalog_database.lake : db.arn],
      [for db in aws_glue_catalog_database.lake :
      "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:table/${db.name}/*"],
    )
  }
  statement {
    sid = "QueryWithAthena"
    actions = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults",
    "athena:StopQueryExecution", "athena:GetWorkGroup"]
    resources = [aws_athena_workgroup.lake.arn]
  }
}

resource "aws_iam_user_policy" "runner" {
  name   = "lakehouse-only"
  user   = aws_iam_user.runner.name
  policy = data.aws_iam_policy_document.runner.json
}

resource "local_sensitive_file" "runner_env" {
  filename        = "${path.module}/runner.env"
  file_permission = "0600"
  content         = <<-EOT
    RUNNER_AWS_ACCESS_KEY_ID=${aws_iam_access_key.runner.id}
    RUNNER_AWS_SECRET_ACCESS_KEY=${aws_iam_access_key.runner.secret}
    RUNNER_AWS_REGION=${var.region}
    MOBILITY_AWS_BUCKET=${aws_s3_bucket.lake.bucket}
  EOT
}

# ---------- cost guardrail ----------

resource "aws_budgets_budget" "monthly" {
  name         = "${local.name}-monthly"
  budget_type  = "COST"
  limit_amount = var.monthly_budget_usd
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 50
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.budget_email]
  }
}
