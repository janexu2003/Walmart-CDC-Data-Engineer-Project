{{
    config(
        materialized = 'incremental',
        unique_key = 'customer_id',
        incremental_strategy = 'merge'
    )
}}

{{ silver_from_cdc('customers', 'customer_id', [
    ('customer_id', 'bigint'),
    ('first_name', 'string'),
    ('last_name', 'string'),
    ('email', 'string'),
    ('phone', 'string'),
    ('city', 'string'),
    ('province', 'string'),
    ('country', 'string'),
    ('created_timestamp', 'timestamp'),
    ('updated_timestamp', 'timestamp'),
    ('is_active', 'string'),
]) }}
