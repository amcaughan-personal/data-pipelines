variable "name" {
  description = "Prefix for the bucket, databases (with underscores) and workgroup."
  type        = string
}

variable "max_bytes_scanned_per_query" {
  description = "Athena stops any query in the workgroup that would scan more than this."
  type        = number
  default     = 1073741824 # 1 GiB: far more than a day of any feed
}
