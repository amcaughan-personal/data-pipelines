# Every pipeline's data: the bucket, a Glue database per layer, and the Athena workgroup.
include "root" {
  path = find_in_parent_folders("root.hcl")
}

terraform {
  source = "${get_repo_root()}/infra/terragrunt/modules/lake"
}

inputs = {
  name = "data-pipelines"
}
