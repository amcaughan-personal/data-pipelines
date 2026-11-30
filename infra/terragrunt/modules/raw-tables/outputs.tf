output "table_names" {
  value = sort(keys(aws_glue_catalog_table.raw))
}
