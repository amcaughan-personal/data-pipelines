# An Athena workgroup: where query results go, and a cap on what one query may scan.
# Its settings override the client's, so every query in it follows them.

resource "aws_athena_workgroup" "this" {
  name          = var.name
  description   = var.description
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    # A runaway query stops here instead of scanning (and billing) more.
    bytes_scanned_cutoff_per_query = var.max_bytes_scanned_per_query

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = var.results_location
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
