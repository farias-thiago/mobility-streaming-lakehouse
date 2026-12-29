output "bucket" {
  description = "Iceberg warehouse and Athena results"
  value       = aws_s3_bucket.lake.bucket
}

output "warehouse" {
  description = "Warehouse path for the Iceberg catalog (Flink and Trino)"
  value       = "s3://${aws_s3_bucket.lake.bucket}/warehouse"
}

output "glue_databases" {
  value = [for db in aws_glue_catalog_database.lake : db.name]
}

output "athena_workgroup" {
  value = aws_athena_workgroup.lake.name
}

output "runner_user" {
  description = "IAM user of the local Flink and Trino; its key is in terraform/runner.env"
  value       = aws_iam_user.runner.arn
}
