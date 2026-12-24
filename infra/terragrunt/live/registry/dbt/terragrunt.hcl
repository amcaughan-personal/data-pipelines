# The registry for the dbt image.
include "root" {
  path = find_in_parent_folders("root.hcl")
}

terraform {
  source = "${get_repo_root()}/infra/terragrunt/modules/ecr-repository"
}

inputs = {
  name = "demo-eks-data-pipelines-dbt"
}
