{{
    config(
        materialized = 'incremental',
        unique_key = 'product_id',
        incremental_strategy = 'merge'
    )
}}

{{ silver_from_cdc('products', 'product_id', [
    ('product_id', 'bigint'),
    ('product_name', 'string'),
    ('category', 'string'),
    ('brand', 'string'),
    ('price', 'decimal(10,2)'),
    ('created_timestamp', 'timestamp'),
    ('updated_timestamp', 'timestamp'),
    ('is_active', 'string'),
]) }}
