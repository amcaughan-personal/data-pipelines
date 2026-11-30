# The container images every pipeline runs: ingest (an API spec in, raw JSON lines in S3 out)
# and dbt (the dbt project, run against Athena).
include "root" {
  path = find_in_parent_folders("root.hcl")
}

terraform {
  source = "${get_repo_root()}/infra/terragrunt/modules/registry"
}

inputs = {
  name   = "data-pipelines"
  images = ["ingest", "dbt"]
}
