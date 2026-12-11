{{
    config(
        materialized = 'incremental',
        unique_key = 'order_id',
        incremental_strategy = 'merge'
    )
}}

{{ silver_from_cdc('orders', 'order_id', [
    ('order_id', 'bigint'),
    ('customer_id', 'bigint'),
    ('store_id', 'bigint'),
    ('order_timestamp', 'timestamp'),
    ('payment_method', 'string'),
    ('order_status', 'string'),
    ('total_amount', 'decimal(12,2)'),
    ('created_timestamp', 'timestamp'),
    ('updated_timestamp', 'timestamp'),
    ('is_active', 'string'),
]) }}
