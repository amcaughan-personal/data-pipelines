# The units this one reads outputs from. Mock outputs let it plan before they exist.

dependency "bucket" {
  config_path = "../../lake/bucket"

  mock_outputs = {
    name = "data-pipelines-lake-000000000000"
    arn  = "arn:aws:s3:::data-pipelines-lake-000000000000"
  }
  mock_outputs_allowed_terraform_commands = ["init", "validate", "plan", "providers", "show"]
}

dependency "raw_database" {
  config_path = "../../lake/databases/raw"

  mock_outputs = {
    name = "data_pipelines_raw"
  }
  mock_outputs_allowed_terraform_commands = ["init", "validate", "plan", "providers", "show"]
}
