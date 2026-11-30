# A Glue database: a namespace for tables, with a default S3 location for the ones created
# in it.

resource "aws_glue_catalog_database" "this" {
  name         = var.name
  description  = var.description
  location_uri = var.location_uri
}
