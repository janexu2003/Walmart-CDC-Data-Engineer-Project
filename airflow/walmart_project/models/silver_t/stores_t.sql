{{
    config(
        materialized = 'incremental',
        unique_key = 'store_id',
        incremental_strategy = 'merge'
    )
}}

{{ silver_from_cdc('stores', 'store_id', [
    ('store_id', 'bigint'),
    ('store_name', 'string'),
    ('city', 'string'),
    ('province', 'string'),
    ('country', 'string'),
    ('created_timestamp', 'timestamp'),
    ('updated_timestamp', 'timestamp'),
    ('is_active', 'string'),
]) }}
