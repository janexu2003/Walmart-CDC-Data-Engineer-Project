{{
    config(
        materialized = 'incremental',
        unique_key = 'employee_id',
        incremental_strategy = 'merge'
    )
}}

{{ silver_from_cdc('employees', 'employee_id', [
    ('employee_id', 'bigint'),
    ('store_id', 'bigint'),
    ('first_name', 'string'),
    ('last_name', 'string'),
    ('email', 'string'),
    ('job_title', 'string'),
    ('salary', 'decimal(10,2)'),
    ('created_timestamp', 'timestamp'),
    ('updated_timestamp', 'timestamp'),
    ('is_active', 'string'),
]) }}
