# payments.merchants since the pipeline's `start`, for deliberate full rebuilds. Its
# listing grows with time, so routine queries use payments-merchants instead.
# Columns come from the feed in pipelines/payments.yaml, the contract ingest checks.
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
  pipeline = yamldecode(file("${get_repo_root()}/pipelines/payments.yaml"))
}

inputs = {
  database_name = dependency.raw_database.outputs.name
  name          = "payments_merchants_history"
  description   = "${local.pipeline.feeds.merchants.spec.description} The whole list once a day, as the API returned it. Everything since ${substr(local.pipeline.start, 0, 10)}, for full rebuilds."
  location      = "s3://${dependency.bucket.outputs.name}/raw/payments/merchants/"
  columns       = local.pipeline.feeds.merchants.columns
  partitions = [
    { name = "snapshot_date", projection = { type = "date", format = "yyyy-MM-dd", range = "${substr(local.pipeline.start, 0, 10)},NOW", interval = "1", "interval.unit" = "DAYS" } },
  ]
}
