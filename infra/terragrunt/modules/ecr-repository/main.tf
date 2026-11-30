# A container registry for one image. Each build pushes an immutable tag (the commit);
# older images are deleted, keeping the newest var.keep_images to roll back to.

resource "aws_ecr_repository" "this" {
  #checkov:skip=CKV_AWS_136:AWS-managed encryption (AES-256) is enough; a customer-managed KMS key adds cost and key management
  name                 = var.name
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  # Images can always be rebuilt from the repo, so destroying the stack may delete them.
  force_delete = true
}

resource "aws_ecr_lifecycle_policy" "this" {
  repository = aws_ecr_repository.this.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the newest ${var.keep_images} images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = var.keep_images
      }
      action = { type = "expire" }
    }]
  })
}
