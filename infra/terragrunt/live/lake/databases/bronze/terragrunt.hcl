# The bronze layer's Glue database.
include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "dependencies" {
  path           = "dependencies.hcl"
  merge_strategy = "deep"
}

terraform {
  source = "${get_repo_root()}/infra/terragrunt/modules/glue-database"
}

inputs = {
  name         = "demo_eks_data_pipelines_bronze"
  description  = "Raw rows with proper types and names, one row per source row. Built by dbt."
  location_uri = "s3://${dependency.bucket.outputs.name}/tables/bronze/"
}
