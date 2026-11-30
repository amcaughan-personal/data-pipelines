include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "dependencies" {
  path           = "dependencies.hcl"
  merge_strategy = "deep"
}

inputs = {
  pipelines_dir     = "${get_repo_root()}/pipelines"
  lake_bucket_name  = dependency.lake.outputs.bucket_name
  raw_database_name = dependency.lake.outputs.database_names["raw"]
}
