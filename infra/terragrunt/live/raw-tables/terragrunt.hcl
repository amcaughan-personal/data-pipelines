# The raw Glue tables, two per feed in pipelines/*.yaml (see the module). Adding a feed to a
# pipeline file adds its tables here.
include "root" {
  path = find_in_parent_folders("root.hcl")
}

terraform {
  source = "${get_repo_root()}/infra/terragrunt/modules/raw-tables"
}

dependency "lake" {
  config_path = "../lake"

  mock_outputs = {
    bucket_name    = "data-pipelines-lake-000000000000"
    database_names = { raw = "data_pipelines_raw" }
  }
  mock_outputs_allowed_terraform_commands = ["init", "validate", "plan", "providers", "show"]
}

inputs = {
  pipelines_dir = "${get_repo_root()}/pipelines"
  bucket_name   = dependency.lake.outputs.bucket_name
  database_name = dependency.lake.outputs.database_names["raw"]
}
