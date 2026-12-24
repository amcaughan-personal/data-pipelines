# The lake bucket, where every pipeline's data lives:
#
#   raw/<pipeline>/<feed>/   what ingest writes: the API's rows as JSON lines
#   tables/<layer>/          the dbt models' tables (bronze, silver, gold)
#   athena-results/          query results, kept a week
#   logs/airflow/            Airflow task logs, kept 30 days
include "root" {
  path = find_in_parent_folders("root.hcl")
}

terraform {
  source = "${get_repo_root()}/infra/terragrunt/modules/s3-bucket"
}

inputs = {
  name              = "demo-eks-data-pipelines-lake-${get_aws_account_id()}"
  expire_after_days = { "athena-results/" = 7, "logs/" = 30 }
}
