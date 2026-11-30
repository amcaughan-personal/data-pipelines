variable "name" {
  type = string
}

variable "description" {
  type = string
}

variable "location_uri" {
  description = "Where tables created in the database go by default, e.g. s3://bucket/tables/silver/."
  type        = string
}
