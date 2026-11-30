# The stacks this one reads outputs from. Mock outputs let it plan before they exist.

dependency "lake" {
  config_path = "../lake"

  mock_outputs = {
    bucket_name    = "data-pipelines-lake-000000000000"
    database_names = { raw = "data_pipelines_raw" }
  }
  mock_outputs_allowed_terraform_commands = ["init", "validate", "plan", "providers", "show"]
}
