variable "name_prefix" {
  description = "The role is named <name_prefix>-pod-<service_account>; eks-platform links a tenant only to roles named after it."
  type        = string
}

variable "namespace" {
  description = "The Kubernetes namespace whose pods may use the role."
  type        = string
}

variable "service_account" {
  description = "The Kubernetes service account whose pods may use the role."
  type        = string
}

variable "statements" {
  description = "What the pods may do."
  type = list(object({
    sid       = string
    actions   = list(string)
    resources = list(string)
  }))
}

variable "permissions_boundary_name" {
  description = "The permissions boundary every role this repo creates carries (personal-infra)."
  type        = string
}
