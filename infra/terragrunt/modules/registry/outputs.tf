output "repository_urls" {
  description = "Each image's repository URL, by image name."
  value       = { for image, repo in aws_ecr_repository.this : image => repo.repository_url }
}
