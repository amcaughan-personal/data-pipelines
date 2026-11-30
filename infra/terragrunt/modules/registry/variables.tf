variable "name" {
  description = "Prefix for the repositories' names: <name>-<image>."
  type        = string
}

variable "images" {
  description = "The images this repo builds, one repository each."
  type        = list(string)
}
