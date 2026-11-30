# The raw Glue tables: one pair per feed in pipelines/*.yaml, over what ingest writes to
# raw/<pipeline>/<feed>/dt=yyyy-MM-dd/hour=HH/. Their columns are the feed's `columns`, the
# same contract ingest checks every response against, so the two can't disagree.
#
# Partition projection computes partitions from the key layout: no crawlers, nothing to
# repair when new hours land. Athena lists one S3 prefix per projected partition for any
# query that doesn't pin its dates, so each feed gets two tables over the same files:
#
# - <pipeline>_<feed>: the last var.window_days days only, so no query lists more than that
#   many days of prefixes however long the pipeline runs. Routine queries use these.
# - <pipeline>_<feed>_history: everything since the pipeline's `start`, for deliberate full
#   rebuilds. Their listing grows with time, but they're run rarely.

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

  pipelines = {
    for file in fileset(var.pipelines_dir, "*.yaml") :
    trimsuffix(file, ".yaml") => yamldecode(file("${var.pipelines_dir}/${file}"))
  }

  feeds = merge([
    for pipeline, definition in local.pipelines : {
      for feed, spec in definition.feeds : "${pipeline}_${feed}" => {
        pipeline    = pipeline
        feed        = feed
        columns     = spec.columns
        description = definition.description
        first_day   = substr(definition.start, 0, 10)
      }
    }
  ]...)

  tables = merge([
    for name, feed in local.feeds : {
      (name) = merge(feed, {
        range_start = "NOW-${var.window_days}DAYS"
        reach       = "The last ${var.window_days} days."
      })
      "${name}_history" = merge(feed, {
        range_start = feed.first_day
        reach       = "Everything since ${feed.first_day}, for full rebuilds."
      })
    }
  ]...)
}

resource "aws_glue_catalog_table" "raw" {
  for_each = local.tables

  database_name = var.database_name
  name          = each.key
  description   = "${each.value.description} Feed ${each.value.feed}, one file per hour, as the API returned it. ${each.value.reach}"
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "classification"              = "json"
    "projection.enabled"          = "true"
    "projection.dt.type"          = "date"
    "projection.dt.format"        = "yyyy-MM-dd"
    "projection.dt.range"         = "${each.value.range_start},NOW"
    "projection.dt.interval"      = "1"
    "projection.dt.interval.unit" = "DAYS"
    "projection.hour.type"        = "integer"
    "projection.hour.range"       = "0,23"
    "projection.hour.digits"      = "2"
    "storage.location.template"   = "s3://${var.bucket_name}/raw/${each.value.pipeline}/${each.value.feed}/dt=$${dt}/hour=$${hour}/"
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
    location      = "s3://${var.bucket_name}/raw/${each.value.pipeline}/${each.value.feed}/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
    }

    dynamic "columns" {
      for_each = each.value.columns
      content {
        name = columns.key
        type = local.athena_types[columns.value]
      }
    }
  }
}
