# cold_chain.readings since the pipeline's `start`, for deliberate full rebuilds. Its
# listing grows with time, so routine queries use cold-chain-readings instead.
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
  name          = "cold_chain_readings_history"
  description   = "${local.pipeline.feeds.readings.spec.description} One file per 5 minutes, in hourly folders, as the API returned it. Everything since ${substr(local.pipeline.start, 0, 10)}, for full rebuilds."
  location      = "s3://${dependency.bucket.outputs.name}/raw/cold_chain/readings/"
  columns       = local.pipeline.feeds.readings.columns
  partitions = [
    { name = "dt", projection = { type = "date", format = "yyyy-MM-dd", range = "${substr(local.pipeline.start, 0, 10)},NOW", interval = "1", "interval.unit" = "DAYS" } },
    { name = "hour", projection = { type = "integer", range = "0,23", digits = "2" } },
  ]
}
