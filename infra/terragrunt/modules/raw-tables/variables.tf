variable "pipelines_dir" {
  description = "Directory holding the pipeline files (pipelines/); their feeds define the tables."
  type        = string
}

variable "bucket_name" {
  description = "The lake bucket."
  type        = string
}

variable "database_name" {
  description = "The lake's raw Glue database."
  type        = string
}

variable "window_days" {
  description = "How many days back the routine tables reach. Bounds what any query on them lists; must cover the longest gap the models catch up after."
  type        = number
  default     = 14
}
