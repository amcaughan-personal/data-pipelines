variable "permissions_boundary_name" {
  description = "personal-infra's permissions boundary for this repo's roles (from root.hcl)."
  type        = string
}

variable "lake_bucket_arn" {
  type = string
}

variable "lake_workgroup_name" {
  type = string
}

variable "lake_database_names" {
  description = "Each layer's Glue database, by layer."
  type        = map(string)
}
