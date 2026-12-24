# The Athena workgroup every query runs in: dbt's and ad-hoc ones.
include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "dependencies" {
  path           = "dependencies.hcl"
  merge_strategy = "deep"
}

terraform {
  source = "${get_repo_root()}/infra/terragrunt/modules/athena-workgroup"
}

inputs = {
  name                        = "demo-eks-data-pipelines"
  description                 = "dbt and ad-hoc queries for demo-eks-data-pipelines"
  results_location            = "s3://${dependency.bucket.outputs.name}/athena-results/"
  max_bytes_scanned_per_query = 1073741824 # 1 GiB: far more than a day of any feed
}
