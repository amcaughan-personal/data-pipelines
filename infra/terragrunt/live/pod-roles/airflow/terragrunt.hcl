# The role our Airflow runs as (service account `airflow`): task logs, written by workers and
# read by the API server, under logs/ in the lake. Nothing else.
include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "dependencies" {
  path           = "dependencies.hcl"
  merge_strategy = "deep"
}

terraform {
  source = "${get_repo_root()}/infra/terragrunt/modules/pod-role"
}

inputs = {
  name_prefix     = "demo-eks-data-pipelines"
  namespace       = "demo-eks-data-pipelines"
  service_account = "airflow"

  statements = [
    {
      sid       = "TaskLogs"
      actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
      resources = ["${dependency.bucket.outputs.arn}/logs/*"]
    },
    {
      sid       = "ListLake"
      actions   = ["s3:ListBucket"]
      resources = [dependency.bucket.outputs.arn]
    },
  ]
}
