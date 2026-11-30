# A Glue table over hourly gzipped JSON-lines files at <location>dt=yyyy-MM-dd/hour=HH/, as
# the API returned them. Partition projection computes the partitions from that layout (no
# crawlers, nothing to repair when new hours land), from var.first_day (a date, or e.g.
# NOW-14DAYS) up to now.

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
}

resource "aws_glue_catalog_table" "this" {
  database_name = var.database_name
  name          = var.name
  description   = var.description
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "classification"              = "json"
    "projection.enabled"          = "true"
    "projection.dt.type"          = "date"
    "projection.dt.format"        = "yyyy-MM-dd"
    "projection.dt.range"         = "${var.first_day},NOW"
    "projection.dt.interval"      = "1"
    "projection.dt.interval.unit" = "DAYS"
    "projection.hour.type"        = "integer"
    "projection.hour.range"       = "0,23"
    "projection.hour.digits"      = "2"
    "storage.location.template"   = "${var.location}dt=$${dt}/hour=$${hour}/"
  }

  partition_keys {
    name = "dt"
    type = "string"
  }

  partition_keys {
    name = "hour"
    type = "string"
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
