include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "dependencies" {
  path           = "dependencies.hcl"
  merge_strategy = "deep"
}

inputs = {
  lake_bucket_arn     = dependency.lake.outputs.bucket_arn
  lake_workgroup_name = dependency.lake.outputs.workgroup_name
  lake_database_names = dependency.lake.outputs.database_names
}
