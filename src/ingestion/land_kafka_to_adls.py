# Databricks notebook source
from pyspark.sql import functions as F

# Environment & storage configuration (parameterized for dev/test/prod isolation)
dbutils.widgets.dropdown("env", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("storage_account", "adlscap", "ADLS Storage Account")
dbutils.widgets.text("container", "capstone", "ADLS Container")
dbutils.widgets.text("secret_scope", "maven_cap", "Key Vault Secret Scope")
dbutils.widgets.dropdown("trigger_mode", "continuous", ["continuous", "available_now"], "Stream Trigger Mode")
dbutils.widgets.text("processing_interval", "10 seconds", "Micro-Batch Interval (Continuous Mode)")

ENV                 = dbutils.widgets.get("env").strip().lower()
assert ENV in {"dev", "test", "prod"}, f"Invalid env '{ENV}'. Must be dev, test, or prod."

STORAGE_ACCOUNT     = dbutils.widgets.get("storage_account").strip()
CONTAINER           = dbutils.widgets.get("container").strip()
SECRET_SCOPE        = dbutils.widgets.get("secret_scope").strip()
TRIGGER_MODE        = dbutils.widgets.get("trigger_mode").strip().lower()
PROCESSING_INTERVAL = dbutils.widgets.get("processing_interval").strip()

# Matches capstone/{env}/landing/{kafka,_meta}
LANDING_BASE       = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{ENV}/landing"
LANDING_KAFKA_BASE = f"{LANDING_BASE}/kafka"
CHECKPOINT_BASE    = f"{LANDING_BASE}/_meta/checkpoints/kafka_to_landing"

# Fetch Confluent Kafka credentials from Azure Key Vault-backed secret scope
KAFKA_BOOTSTRAP  = dbutils.secrets.get(scope=SECRET_SCOPE, key="bootstrap-servers-kafka")
KAFKA_API_KEY    = dbutils.secrets.get(scope=SECRET_SCOPE, key="api-key-kafka")
KAFKA_API_SECRET = dbutils.secrets.get(scope=SECRET_SCOPE, key="api-secret-kafka")

JAAS_CONFIG = (
    'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="{KAFKA_API_KEY}" password="{KAFKA_API_SECRET}";'
)

# COMMAND ----------

def start_kafka_to_adls_stream(topic_name: str):
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic_name)
        .option("startingOffsets", "earliest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", JAAS_CONFIG)
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_json_value"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("_landed_at"),
        )
    )


    writer = (
        raw_stream.writeStream
        .format("json")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/{topic_name}")
        .option("path", f"{LANDING_KAFKA_BASE}/{topic_name}")
    )

    if TRIGGER_MODE == "available_now":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=PROCESSING_INTERVAL)

    query = writer.start()
    print(f"Started stream for '{topic_name}' -> {LANDING_KAFKA_BASE}/{topic_name} (mode={TRIGGER_MODE})")
    return query


queries = [
    start_kafka_to_adls_stream("online_orders"),
    start_kafka_to_adls_stream("inventory_events"),
]

try:
    for q in queries:
        q.awaitTermination()
except KeyboardInterrupt:
    print("Stopping Kafka-to-ADLS landing streams...")
    for q in queries:
        if q.isActive:
            q.stop()
    print("All Kafka-to-ADLS streams stopped.")

# COMMAND ----------

for q in spark.streams.active:
    print("Stopping:", q.name or q.id)
    q.stop()

# COMMAND ----------

