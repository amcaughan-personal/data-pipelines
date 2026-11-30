# The stacks this one reads outputs from. Mock outputs let it plan before they exist.

dependency "lake" {
  config_path = "../../lake"

  mock_outputs = {
    bucket_arn     = "arn:aws:s3:::data-pipelines-lake-000000000000"
    workgroup_name = "data-pipelines"
    database_names = {
      raw    = "data_pipelines_raw"
      bronze = "data_pipelines_bronze"
      silver = "data_pipelines_silver"
      gold   = "data_pipelines_gold"
    }
  }
  mock_outputs_allowed_terraform_commands = ["init", "validate", "plan", "providers", "show"]
}
