# The raw Glue tables: two per feed in pipelines/*.yaml, over what ingest writes to
# raw/<pipeline>/<feed>/. Their columns are the feed's `columns`, the same contract ingest
# checks every response against, so the two can't disagree. Adding a feed to a pipeline
# file adds its tables here.
#
# Athena lists one S3 prefix per projected partition for any query that doesn't pin its
# dates, so each feed gets two tables over the same files:
#
# - <pipeline>_<feed>: the last 14 days only, so no query lists more than that many days of
#   prefixes however long the pipeline runs. Routine queries use these. 14 days must cover
#   the longest gap the models catch up after.
# - <pipeline>_<feed>_history: everything since the pipeline's `start`, for deliberate full
#   rebuilds. Their listing grows with time, but they're run rarely.

locals {
  pipelines = {
    for file in fileset(var.pipelines_dir, "*.yaml") :
    trimsuffix(file, ".yaml") => yamldecode(file("${var.pipelines_dir}/${file}"))
  }

  feeds = merge([
    for pipeline, definition in local.pipelines : {
      for feed, spec in definition.feeds : "${pipeline}_${feed}" => {
        location    = "s3://${var.lake_bucket_name}/raw/${pipeline}/${feed}/"
        columns     = spec.columns
        description = "${definition.description} Feed ${feed}, one file per hour, as the API returned it."
        start_day   = substr(definition.start, 0, 10)
      }
    }
  ]...)
}

module "recent" {
  source   = "../../modules/glue-raw-table"
  for_each = local.feeds

  database_name = var.raw_database_name
  name          = each.key
  description   = "${each.value.description} The last 14 days."
  location      = each.value.location
  columns       = each.value.columns
  first_day     = "NOW-14DAYS"
}

module "history" {
  source   = "../../modules/glue-raw-table"
  for_each = local.feeds

  database_name = var.raw_database_name
  name          = "${each.key}_history"
  description   = "${each.value.description} Everything since ${each.value.start_day}, for full rebuilds."
  location      = each.value.location
  columns       = each.value.columns
  first_day     = each.value.start_day
}

output "table_names" {
  value = sort(concat(
    [for table in module.recent : table.name],
    [for table in module.history : table.name],
  ))
}
