--SELECT * FROM walmart_dev.bronze.customers

--create silver layer techniques: 2 layers of silver-silver techinque and silver business


--materialized = 'incremental'
--unique_key = 'order_id' to perform upsert in silver technique
SELECT * FROM {{ source('walmart_databricks','orders')}}