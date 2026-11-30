# Where every pipeline's data lives: one bucket, a Glue database per layer, and the Athena
# workgroup every query runs in.
#
#   raw/<pipeline>/<feed>/   what ingest writes: the API's rows as JSON lines
#   tables/<layer>/          the dbt models' tables (bronze, silver, gold)
#   athena-results/          query results, kept a week
#
# The raw tables are in live/raw-tables; dbt creates and replaces the model tables.

data "aws_caller_identity" "current" {}

locals {
  layers = {
    raw    = { prefix = "raw", description = "Rows as the API returned them, two tables per feed (live/raw-tables)." }
    bronze = { prefix = "tables/bronze", description = "Raw rows with proper types and names, one row per source row. Built by dbt." }
    silver = { prefix = "tables/silver", description = "Cleaned, deduplicated and joined. Built by dbt." }
    gold   = { prefix = "tables/gold", description = "Metrics and the tables dashboards read. Built by dbt." }
  }
}

module "bucket" {
  source = "../../modules/s3-bucket"

  name              = "data-pipelines-lake-${data.aws_caller_identity.current.account_id}"
  expire_after_days = { "athena-results/" = 7 }
}

module "database" {
  source   = "../../modules/glue-database"
  for_each = local.layers

  name         = "data_pipelines_${each.key}"
  description  = each.value.description
  location_uri = "s3://${module.bucket.name}/${each.value.prefix}/"
}

module "workgroup" {
  source = "../../modules/athena-workgroup"

  name                        = "data-pipelines"
  description                 = "dbt and ad-hoc queries for data-pipelines"
  results_location            = "s3://${module.bucket.name}/athena-results/"
  max_bytes_scanned_per_query = 1073741824 # 1 GiB: far more than a day of any feed
}

output "bucket_name" {
  value = module.bucket.name
}

output "bucket_arn" {
  value = module.bucket.arn
}

output "workgroup_name" {
  value = module.workgroup.name
}

output "database_names" {
  description = "Each layer's Glue database, by layer."
  value       = { for layer, database in module.database : layer => database.name }
}
