# cold_chain.readings, the last 14 days only. Athena lists one S3 prefix per projected
# partition for any query that doesn't pin its dates, so routine queries use this table and
# never list more than 14 days of prefixes, however long the pipeline runs. 14 days must
# cover the longest gap the models catch up after.
# Columns come from the feed in pipelines/cold_chain.yaml, the contract ingest checks.
include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "dependencies" {
  path           = "dependencies.hcl"
  merge_strategy = "deep"
}

terraform {
  source = "${get_repo_root()}/infra/terragrunt/modules/glue-raw-table"
}

locals {
  pipeline = yamldecode(file("${get_repo_root()}/pipelines/cold_chain.yaml"))
}

inputs = {
  database_name = dependency.raw_database.outputs.name
  name          = "cold_chain_readings"
  description   = "${local.pipeline.feeds.readings.spec.description} One file per 5 minutes, in hourly folders, as the API returned it. The last 14 days."
  location      = "s3://${dependency.bucket.outputs.name}/raw/cold_chain/readings/"
  columns       = local.pipeline.feeds.readings.columns
  partitions = [
    { name = "dt", projection = { type = "date", format = "yyyy-MM-dd", range = "NOW-14DAYS,NOW", interval = "1", "interval.unit" = "DAYS" } },
    { name = "hour", projection = { type = "integer", range = "0,23", digits = "2" } },
  ]
}
