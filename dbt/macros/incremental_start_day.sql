{#
    The first day an incremental model's run merges in: the day before the latest one it holds,
    in case the last run missed some of that day's hours. Returned as a 'yyyy-MM-dd' constant to
    write into the query: Athena only skips raw partitions for constants, and with a subquery it
    would list every one.

    Refuses to run when the model is empty, or when that day is older than the routine raw
    tables reach (a normal run would silently skip days): both say how to catch up.
#}
{% macro incremental_start_day() %}
    {% if not (is_incremental() and execute) %}
        {{ return('1970-01-01') }}
    {% endif %}
    {% set start_day = run_query(
        "select date_format(max(event_at) - interval '1' day, '%Y-%m-%d') from " ~ this
    ).columns[0].values()[0] %}
    {% set window_start = (
        modules.datetime.datetime.utcnow().date()
        - modules.datetime.timedelta(days=var('raw_window_days') - 1)
    ).isoformat() %}
    {% if start_day is none %}
        {{ exceptions.raise_compiler_error(
            this ~ " is empty. Rebuild it: dbt build --full-refresh --vars '{backfill: true}'"
        ) }}
    {% elif start_day < window_start and not var('backfill') %}
        {{ exceptions.raise_compiler_error(
            this ~ " was last loaded up to " ~ start_day ~ ", before the raw tables' "
            ~ var('raw_window_days') ~ "-day window, so a normal run would skip days. Catch up from "
            ~ "the history tables: dbt build --select " ~ this.identifier ~ "+ --vars '{backfill: true}'"
        ) }}
    {% endif %}
    {{ return(start_day) }}
{% endmacro %}
