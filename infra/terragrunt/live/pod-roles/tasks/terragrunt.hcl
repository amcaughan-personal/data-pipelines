# The role every pipeline task runs as (service account `tasks`): ingest writes the API's
# rows to the lake's raw/ prefix; dbt reads them through Athena and writes its layers.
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

locals {
  glue = "arn:aws:glue:us-east-2:${get_aws_account_id()}"
}

inputs = {
  name_prefix     = "demo-eks-data-pipelines"
  namespace       = "demo-eks-data-pipelines"
  service_account = "tasks"

  statements = [
    # Where the data-simulator API publishes its address.
    {
      sid       = "ReadApiAddress"
      actions   = ["ssm:GetParameter"]
      resources = ["arn:aws:ssm:us-east-2:${get_aws_account_id()}:parameter/services/data-simulator-api/*"]
    },
    {
      sid       = "UseLakeFiles"
      actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
      resources = ["${dependency.bucket.outputs.arn}/*"]
    },
    {
      sid       = "ListLake"
      actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
      resources = [dependency.bucket.outputs.arn]
    },
    {
      sid = "QueryInWorkgroup"
      actions = [
        "athena:StartQueryExecution", "athena:StopQueryExecution",
        "athena:GetQueryExecution", "athena:GetQueryResults", "athena:GetWorkGroup",
      ]
      resources = ["arn:aws:athena:us-east-2:${get_aws_account_id()}:workgroup/${dependency.workgroup.outputs.name}"]
    },
    # dbt-athena reads the data catalog's metadata (which catalog, which tables) before queries.
    {
      sid       = "ReadDataCatalog"
      actions   = ["athena:GetDataCatalog", "athena:ListTableMetadata"]
      resources = ["arn:aws:athena:us-east-2:${get_aws_account_id()}:datacatalog/AwsDataCatalog"]
    },
    # dbt lists the catalog's databases and reads table definitions while it plans a run.
    {
      sid = "ReadCatalog"
      actions = [
        "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
        "glue:GetPartition", "glue:GetPartitions", "glue:BatchGetPartition",
      ]
      resources = flatten([
        "${local.glue}:catalog",
        [for db in [dependency.raw_database, dependency.bronze_database, dependency.silver_database, dependency.gold_database] :
        ["${local.glue}:database/${db.outputs.name}", "${local.glue}:table/${db.outputs.name}/*"]],
      ])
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
      resources = flatten([
        "${local.glue}:catalog",
        [for db in [dependency.bronze_database, dependency.silver_database, dependency.gold_database] :
        ["${local.glue}:database/${db.outputs.name}", "${local.glue}:table/${db.outputs.name}/*"]],
      ])
    },
  ]
}
