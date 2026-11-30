# One container registry per image this repo builds. Each build pushes an immutable tag (the
# commit), and pipelines run a tagged image; older images are deleted, keeping the one before
# the current to roll back to.

resource "aws_ecr_repository" "this" {
  #checkov:skip=CKV_AWS_136:AWS-managed encryption (AES-256) is enough; a customer-managed KMS key adds cost and key management
  for_each = toset(var.images)

  name                 = "${var.name}-${each.key}"
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  # Images can always be rebuilt from the repo, so destroying the stack may delete them.
  force_delete = true
}

resource "aws_ecr_lifecycle_policy" "this" {
  for_each = aws_ecr_repository.this

  repository = each.value.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the current image and the one before it"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 2
      }
      action = { type = "expire" }
    }]
  })
}
