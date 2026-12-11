{#
    Builds one silver_t table from the Debezium change log (bronze.cdc_events).

    For each key it keeps the LATEST change event (highest LSN), then turns the
    event JSON back into typed columns:
      - insert / update / snapshot (op c, u, r): values come from `after`
      - delete (op d): values come from `before` (full row, thanks to
        REPLICA IDENTITY FULL), is_active is forced to 'N' and
        updated_timestamp to the time of the delete. The row is kept
        (soft delete), so snapshots record the deletion as a new version.

    Debezium sends TIMESTAMP columns as microseconds since 1970-01-01 and
    NUMERIC columns as strings, which is why timestamps use timestamp_micros().

    Arguments:
      table_name: table name in Postgres, e.g. 'orders'
      unique_key: primary key column, e.g. 'order_id'
      columns:    ordered list of (column_name, spark_type) pairs
#}
{% macro silver_from_cdc(table_name, unique_key, columns) %}

WITH events AS (
    SELECT
        *,
        CASE WHEN op = 'd' THEN before_json ELSE after_json END AS row_json
    FROM {{ source('walmart_databricks', 'cdc_events') }}
    WHERE table_name = '{{ table_name }}'
    {% if is_incremental() %}
      AND _ingested_at > (
          SELECT COALESCE(MAX(_ingested_at), TIMESTAMP '1900-01-01') FROM {{ this }}
      )
    {% endif %}
),

latest AS (
    SELECT *
    FROM events
    WHERE row_json IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY get_json_object(row_json, '$.{{ unique_key }}')
        ORDER BY lsn DESC, ts_ms DESC, eh_offset DESC
    ) = 1
)

SELECT
    {% for col, typ in columns %}
    {%- set raw_value = "get_json_object(row_json, '$." ~ col ~ "')" -%}
    {%- if col == 'is_active' -%}
        CASE WHEN op = 'd' THEN 'N' ELSE {{ raw_value }} END AS {{ col }},
    {%- elif col == 'updated_timestamp' -%}
        CASE WHEN op = 'd' THEN timestamp_millis(ts_ms)
             ELSE timestamp_micros(CAST({{ raw_value }} AS BIGINT)) END AS {{ col }},
    {%- elif typ == 'timestamp' -%}
        timestamp_micros(CAST({{ raw_value }} AS BIGINT)) AS {{ col }},
    {%- else -%}
        CAST({{ raw_value }} AS {{ typ }}) AS {{ col }},
    {%- endif %}
    {% endfor %}
    op = 'd'            AS _is_deleted,
    op                  AS _cdc_op,
    lsn                 AS _cdc_lsn,
    _ingested_at,
    current_timestamp() AS processed_at
FROM latest

{% endmacro %}
