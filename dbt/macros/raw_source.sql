{#
    The raw table a model reads. The routine raw tables cover only the last 14 days, so a query
    on them never lists more than that many days of S3 prefixes. With --vars '{backfill: true}'
    models read the <table>_history tables instead, which reach back to the pipeline's start:
    for catching up after a long gap, or rebuilding everything with --full-refresh.
#}
{% macro raw_source(pipeline, feed) %}
    {{ return(source(pipeline, pipeline ~ '_' ~ feed ~ ('_history' if var('backfill') else ''))) }}
{% endmacro %}
