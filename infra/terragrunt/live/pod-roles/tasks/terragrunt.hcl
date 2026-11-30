# The role every pipeline task runs as (service account `tasks`): ingest writes the API's
# rows to the lake's raw/ prefix; dbt reads them through Athena and writes its layers.
include "root" {
  path = find_in_parent_folders("root.hcl")
}

terraform {
  source = "${get_repo_root()}/infra/terragrunt/modules/pod-role"
}

dependency "lake" {
  config_path = "../../lake"

  mock_outputs = {
    bucket_arn     = "arn:aws:s3:::data-pipelines-lake-000000000000"
    workgroup_name = "data-pipelines"
    database_names = { raw = "data_pipelines_raw", bronze = "data_pipelines_bronze", silver = "data_pipelines_silver", gold = "data_pipelines_gold" }
  }
  mock_outputs_allowed_terraform_commands = ["init", "validate", "plan", "providers", "show"]
}

locals {
  glue   = "arn:aws:glue:us-east-2:${get_aws_account_id()}"
  layers = ["bronze", "silver", "gold"]
}

inputs = {
  name_prefix     = "data-pipelines"
  namespace       = "data-pipelines"
  service_account = "tasks"

  statements = [
    {
      sid       = "UseLakeFiles"
      actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
      resources = ["${dependency.lake.outputs.bucket_arn}/*"]
    },
    {
      sid       = "ListLake"
      actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
      resources = [dependency.lake.outputs.bucket_arn]
    },
    {
      sid = "QueryInWorkgroup"
      actions = [
        "athena:StartQueryExecution", "athena:StopQueryExecution",
        "athena:GetQueryExecution", "athena:GetQueryResults", "athena:GetWorkGroup",
      ]
      resources = ["arn:aws:athena:us-east-2:${get_aws_account_id()}:workgroup/${dependency.lake.outputs.workgroup_name}"]
    },
    # dbt lists the catalog's databases and reads table definitions while it plans a run.
    {
      sid = "ReadCatalog"
      actions = [
        "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
        "glue:GetPartition", "glue:GetPartitions", "glue:BatchGetPartition",
      ]
      resources = concat(
        ["${local.glue}:catalog"],
        [for db in values(dependency.lake.outputs.database_names) : "${local.glue}:database/${db}"],
        [for db in values(dependency.lake.outputs.database_names) : "${local.glue}:table/${db}/*"],
      )
    },
    # dbt creates and replaces the model tables; the raw tables belong to Terraform.
    {
      sid = "WriteModelLayers"
      actions = [
        "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable", "glue:BatchDeleteTable",
        "glue:GetTableVersions", "glue:DeleteTableVersion", "glue:BatchDeleteTableVersion",
        "glue:CreatePartition", "glue:BatchCreatePartition", "glue:UpdatePartition",
        "glue:DeletePartition", "glue:BatchDeletePartition",
      ]
      resources = concat(
        ["${local.glue}:catalog"],
        [for l in local.layers : "${local.glue}:database/${dependency.lake.outputs.database_names[l]}"],
        [for l in local.layers : "${local.glue}:table/${dependency.lake.outputs.database_names[l]}/*"],
      )
    },
  ]
}
