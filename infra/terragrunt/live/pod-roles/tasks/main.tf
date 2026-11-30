# The role every pipeline task runs as (service account `tasks`): ingest writes the API's
# rows to the lake's raw/ prefix; dbt reads them through Athena and writes its layers.

data "aws_caller_identity" "current" {}

locals {
  glue         = "arn:aws:glue:us-east-2:${data.aws_caller_identity.current.account_id}"
  databases    = values(var.lake_database_names)
  model_layers = [for layer in ["bronze", "silver", "gold"] : var.lake_database_names[layer]]
}

module "role" {
  source = "../../../modules/pod-role"

  name_prefix               = "data-pipelines"
  namespace                 = "data-pipelines"
  service_account           = "tasks"
  permissions_boundary_name = var.permissions_boundary_name

  statements = [
    {
      sid       = "UseLakeFiles"
      actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
      resources = ["${var.lake_bucket_arn}/*"]
    },
    {
      sid       = "ListLake"
      actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
      resources = [var.lake_bucket_arn]
    },
    {
      sid = "QueryInWorkgroup"
      actions = [
        "athena:StartQueryExecution", "athena:StopQueryExecution",
        "athena:GetQueryExecution", "athena:GetQueryResults", "athena:GetWorkGroup",
      ]
      resources = ["arn:aws:athena:us-east-2:${data.aws_caller_identity.current.account_id}:workgroup/${var.lake_workgroup_name}"]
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
        [for db in local.databases : "${local.glue}:database/${db}"],
        [for db in local.databases : "${local.glue}:table/${db}/*"],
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
        [for db in local.model_layers : "${local.glue}:database/${db}"],
        [for db in local.model_layers : "${local.glue}:table/${db}/*"],
      )
    },
  ]
}

output "role_arn" {
  value = module.role.role_arn
}
