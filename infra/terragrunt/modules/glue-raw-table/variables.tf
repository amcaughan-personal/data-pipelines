variable "database_name" {
  type = string
}

variable "name" {
  type = string
}

variable "description" {
  type = string
}

variable "location" {
  description = "The S3 prefix holding the partition folders, ending in a slash."
  type        = string
}

variable "columns" {
  description = "Column names and their API types (integer, number, string, boolean, timestamp)."
  type        = map(string)
}

variable "partitions" {
  description = <<-EOT
    One folder level each, in order: its name and its Athena partition projection settings
    (each becomes projection.<name>.<setting>), e.g.
    { name = "dt", projection = { type = "date", format = "yyyy-MM-dd", range = "NOW-14DAYS,NOW", interval = "1", "interval.unit" = "DAYS" } }
  EOT
  type = list(object({
    name       = string
    projection = map(string)
  }))
}
