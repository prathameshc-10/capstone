# Databricks notebook source
# ==============================================================================
# Cell 1: Environment, ADLS Paths & Confluent Kafka Credentials
# ==============================================================================
from pyspark.sql import functions as F

# Environment & storage configuration (parameterized for dev/test/prod isolation)
dbutils.widgets.dropdown("env", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("storage_account", "adlscap1", "ADLS Storage Account")
dbutils.widgets.text("container", "capstone", "ADLS Container")
dbutils.widgets.text("secret_scope", "maven_cap", "Key Vault Secret Scope")
dbutils.widgets.dropdown("trigger_mode", "available_now", ["continuous", "available_now"], "Stream Trigger Mode")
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

# ==============================================================================
# Cell 2: Start Kafka-to-ADLS Structured Streaming Queries
# ==============================================================================
# Stop any already-running streams for these topics before restarting (prevents checkpoint locks)
for active_q in spark.streams.active:
    if active_q.name in {"land_online_orders", "land_inventory_events"}:
        print(f"Stopping previous stream: {active_q.name}")
        active_q.stop()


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
        .queryName(f"land_{topic_name}")
        .format("json")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/{topic_name}")
        .option("path", f"{LANDING_KAFKA_BASE}/{topic_name}")
    )

    if TRIGGER_MODE == "available_now":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=PROCESSING_INTERVAL)

    query = writer.start()
    print(f"Started stream 'land_{topic_name}' -> {LANDING_KAFKA_BASE}/{topic_name} (mode={TRIGGER_MODE})")
    return query


queries = [
    start_kafka_to_adls_stream("online_orders"),
    start_kafka_to_adls_stream("inventory_events"),
]

if TRIGGER_MODE == "available_now":
    # Drains currently available Kafka messages and exits automatically
    for q in queries:
        q.awaitTermination()
    print("Finished draining available Kafka records to ADLS.")
else:
    # Skip awaitTermination() so background streams continue while keeping the notebook unlocked
    print("Streams are running continuously in the background. Run Cell 3 individually whenever you want to stop them.")

# COMMAND ----------

# ==============================================================================
# Cell 3: Manual Stop Utility (Run individually to stop continuous streams)
# ==============================================================================
if TRIGGER_MODE == "available_now":
    print("Trigger mode is 'available_now' — streams already drained and exited in Cell 2.")
else:
    active_streams = [
        q for q in spark.streams.active
        if q.name in {"land_online_orders", "land_inventory_events"}
    ]
    if not active_streams:
        print("No active Kafka landing streams running.")
    else:
        for q in active_streams:
            print(f"Stopping stream: {q.name or q.id}")
            q.stop()
        print("All Kafka landing streams stopped cleanly.")

# COMMAND ----------


