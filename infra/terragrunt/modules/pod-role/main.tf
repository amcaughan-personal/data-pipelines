# An IAM role for one Kubernetes service account's pods, through EKS Pod Identity.
# eks-platform links the service account to the role (its tenants stack); this role trusts
# only pods with that namespace and service account, whichever cluster links it. It carries
# the repo's permissions boundary, which caps what its policy can grant.

data "aws_caller_identity" "current" {}

locals {
  account = data.aws_caller_identity.current.account_id
}

# Pod Identity tags each credential request with the pod's namespace and service account.
data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole", "sts:TagSession"]
    principals {
      type        = "Service"
      identifiers = ["pods.eks.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:RequestTag/kubernetes-namespace"
      values   = [var.namespace]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:RequestTag/kubernetes-service-account"
      values   = [var.service_account]
    }
  }
}

data "aws_iam_policy_document" "this" {
  dynamic "statement" {
    for_each = var.statements
    content {
      sid       = statement.value.sid
      actions   = statement.value.actions
      resources = statement.value.resources
    }
  }
}

resource "aws_iam_role" "this" {
  name                 = "${var.name_prefix}-pod-${var.service_account}"
  description          = "Pods of service account ${var.namespace}/${var.service_account} (EKS Pod Identity)"
  assume_role_policy   = data.aws_iam_policy_document.assume.json
  permissions_boundary = "arn:aws:iam::${local.account}:policy/${var.permissions_boundary_name}"
}

resource "aws_iam_role_policy" "this" {
  name   = var.service_account
  role   = aws_iam_role.this.id
  policy = data.aws_iam_policy_document.this.json
}
