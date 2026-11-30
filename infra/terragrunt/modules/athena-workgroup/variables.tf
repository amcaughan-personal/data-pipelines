variable "name" {
  type = string
}

variable "description" {
  type = string
}

variable "results_location" {
  description = "Where query results go, e.g. s3://bucket/athena-results/."
  type        = string
}

variable "max_bytes_scanned_per_query" {
  description = "Athena stops any query that would scan more than this."
  type        = number
}
