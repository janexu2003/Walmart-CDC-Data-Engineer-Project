{{
    config(
        materialized = 'incremental',
        unique_key = 'order_item_id',
        incremental_strategy = 'merge'
    )
}}

{{ silver_from_cdc('order_items', 'order_item_id', [
    ('order_item_id', 'bigint'),
    ('order_id', 'bigint'),
    ('product_id', 'bigint'),
    ('quantity', 'int'),
    ('unit_price', 'decimal(10,2)'),
    ('line_amount', 'decimal(12,2)'),
    ('created_timestamp', 'timestamp'),
    ('updated_timestamp', 'timestamp'),
    ('is_active', 'string'),
]) }}
