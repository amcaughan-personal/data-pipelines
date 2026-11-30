variable "pipelines_dir" {
  description = "Directory holding the pipeline files (pipelines/); their feeds define the tables."
  type        = string
}

variable "lake_bucket_name" {
  type = string
}

variable "raw_database_name" {
  type = string
}
