# Databricks notebook source
# MAGIC %md
# MAGIC # CDC: Event Hubs → `bronze.cdc_events`
# MAGIC
# MAGIC Debezium sends every INSERT / UPDATE / DELETE from the source Postgres to
# MAGIC one Azure Event Hub. This notebook reads that hub through its Kafka
# MAGIC endpoint with `trigger(availableNow=True)`: it processes everything that
# MAGIC arrived since the last run, then stops (streaming semantics, batch cost).
# MAGIC
# MAGIC Output: one append-only table with one row per change event.
# MAGIC The checkpoint remembers the last offset read, so no event is read twice.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("eh_namespace", "")          # e.g. walmart-cdc-ns  (no .servicebus...)
dbutils.widgets.text("eh_name", "walmart-cdc")    # the event hub (Kafka topic)
dbutils.widgets.text("catalog", "walmart_dev")
dbutils.widgets.text("target_schema", "bronze")
dbutils.widgets.text("secret_scope", "walmart")
dbutils.widgets.text("eh_secret_key", "eventhubs_conn")
dbutils.widgets.text("source_name", "")           # optional: keep only events from this Debezium topic prefix

eh_namespace = dbutils.widgets.get("eh_namespace")
eh_name = dbutils.widgets.get("eh_name")
source_name = dbutils.widgets.get("source_name").strip()
catalog = dbutils.widgets.get("catalog")
target_schema = dbutils.widgets.get("target_schema")

if not eh_namespace:
    raise ValueError("eh_namespace is empty. Set it as a job parameter.")

eh_conn = dbutils.secrets.get(
    dbutils.widgets.get("secret_scope"), dbutils.widgets.get("eh_secret_key")
)

target_table = f"{catalog}.{target_schema}.cdc_events"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{target_schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{target_schema}.checkpoints")
checkpoint = f"/Volumes/{catalog}/{target_schema}/checkpoints/cdc_events"

# COMMAND ----------

kafka_options = {
    "kafka.bootstrap.servers": f"{eh_namespace}.servicebus.windows.net:9093",
    "subscribe": eh_name,
    "startingOffsets": "earliest",          # only used on the very first run
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="$ConnectionString" password="{eh_conn}";'
    ),
    "kafka.request.timeout.ms": "60000",
    "kafka.session.timeout.ms": "30000",
    "failOnDataLoss": "false",
}

raw = spark.readStream.format("kafka").options(**kafka_options).load()

value = F.col("value").cast("string")
events = (
    raw.where(F.col("value").isNotNull())
    .where(
        F.lit(source_name == "")
        | (F.get_json_object(value, "$.source.name") == F.lit(source_name))
    )
    .select(
        F.get_json_object(value, "$.source.table").alias("table_name"),
        F.get_json_object(value, "$.op").alias("op"),                 # r=snapshot c=insert u=update d=delete
        F.get_json_object(value, "$.ts_ms").cast("bigint").alias("ts_ms"),
        F.get_json_object(value, "$.source.lsn").cast("bigint").alias("lsn"),
        F.get_json_object(value, "$.before").alias("before_json"),
        F.get_json_object(value, "$.after").alias("after_json"),
        F.col("partition").alias("eh_partition"),
        F.col("offset").alias("eh_offset"),
        F.col("timestamp").alias("eh_enqueued_at"),
        F.current_timestamp().alias("_ingested_at"),
    )
)

query = (
    events.writeStream
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .toTable(target_table)
)
query.awaitTermination()

# COMMAND ----------

progress = query.recentProgress
rows = sum(p.get("numInputRows", 0) for p in progress)
print(f"✓ {target_table}: +{rows} change events")

summary = (
    spark.table(target_table)
    .groupBy("table_name", "op").count()
    .orderBy("table_name", "op")
)
display(summary)

dbutils.notebook.exit(str({"new_events": rows}))
