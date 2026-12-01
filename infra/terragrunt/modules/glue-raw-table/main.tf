# A Glue table over gzipped JSON-lines files as the API returned them, under var.location in
# one folder level per partition (e.g. dt=2026-11-29/hour=07/). Partition projection computes
# the partitions from var.partitions (no crawlers, nothing to repair when new files land).

locals {
  # API column types -> Athena types. Timestamps stay as the API's ISO 8601 strings here;
  # the bronze models parse them.
  athena_types = {
    integer   = "bigint"
    number    = "double"
    string    = "string"
    boolean   = "boolean"
    timestamp = "string"
  }

  # projection.<partition>.<setting> for every partition's projection settings.
  projection = merge([
    for partition in var.partitions : {
      for setting, value in partition.projection : "projection.${partition.name}.${setting}" => value
    }
  ]...)

  # <location><name>=${name}/ for each partition, e.g. dt=${dt}/hour=${hour}/
  template = "${var.location}${join("", [for partition in var.partitions : format("%s=$${%s}/", partition.name, partition.name)])}"
}

resource "aws_glue_catalog_table" "this" {
  database_name = var.database_name
  name          = var.name
  description   = var.description
  table_type    = "EXTERNAL_TABLE"

  parameters = merge(local.projection, {
    "classification"            = "json"
    "projection.enabled"        = "true"
    "storage.location.template" = local.template
  })

  dynamic "partition_keys" {
    for_each = var.partitions
    content {
      name = partition_keys.value.name
      type = "string"
    }
  }

  storage_descriptor {
    location      = var.location
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
    }

    dynamic "columns" {
      for_each = var.columns
      content {
        name = columns.key
        type = local.athena_types[columns.value]
      }
    }
  }
}
