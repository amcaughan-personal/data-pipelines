# payments.transactions since the pipeline's `start`, for deliberate full rebuilds. Its
# listing grows with time, so routine queries use payments-transactions instead.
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
  name          = "payments_transactions_history"
  description   = "${local.pipeline.feeds.transactions.spec.description} One file per hour, as the API returned it. Everything since ${substr(local.pipeline.start, 0, 10)}, for full rebuilds."
  location      = "s3://${dependency.bucket.outputs.name}/raw/payments/transactions/"
  columns       = local.pipeline.feeds.transactions.columns
  partitions = [
    { name = "dt", projection = { type = "date", format = "yyyy-MM-dd", range = "${substr(local.pipeline.start, 0, 10)},NOW", interval = "1", "interval.unit" = "DAYS" } },
    { name = "hour", projection = { type = "integer", range = "0,23", digits = "2" } },
  ]
}
