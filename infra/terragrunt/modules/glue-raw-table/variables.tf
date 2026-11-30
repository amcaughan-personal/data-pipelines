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
  description = "The S3 prefix holding the dt=/hour= folders, ending in a slash."
  type        = string
}

variable "columns" {
  description = "Column names and their API types (integer, number, string, boolean, timestamp)."
  type        = map(string)
}

variable "first_day" {
  description = "Where the projected partitions start: a yyyy-MM-dd date, or relative, e.g. NOW-14DAYS."
  type        = string
}
