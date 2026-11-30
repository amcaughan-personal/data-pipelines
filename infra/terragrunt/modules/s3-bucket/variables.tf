variable "name" {
  type = string
}

variable "expire_after_days" {
  description = "Prefixes whose objects expire, and after how many days, e.g. { \"athena-results/\" = 7 }."
  type        = map(number)
  default     = {}
}
