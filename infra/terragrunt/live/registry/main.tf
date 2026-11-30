# The container images every pipeline runs: ingest (an API spec in, raw JSON lines in S3
# out) and dbt (the dbt project, run against Athena).

module "repository" {
  source   = "../../modules/ecr-repository"
  for_each = toset(["ingest", "dbt"])

  name = "data-pipelines-${each.key}"
}

output "repository_urls" {
  description = "Each image's repository URL, by image name."
  value       = { for image, repository in module.repository : image => repository.repository_url }
}
