# Databricks notebook source
import uuid
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType, TimestampType
)

# Environment-parameterized paths (matches bronze_batch Pipeline Settings)
ENV             = spark.conf.get("maven.env", "dev").strip().lower()
STORAGE_ACCOUNT = spark.conf.get("maven.storage_account", "adlscap").strip()
CONTAINER       = spark.conf.get("maven.container", "capstone").strip()
BRONZE_SCHEMA   = spark.conf.get("bronze_schema", "bronze").strip()
BATCH_ID        = spark.conf.get("maven.batch_id", str(uuid.uuid4())).strip()

LANDING_KAFKA_BASE = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{ENV}/landing/kafka"

# Explicit envelope schema keeps raw_json_value as an unparsed STRING for Silver JSON parsing & quarantine
KAFKA_ENVELOPE_SCHEMA = StructType([
    StructField("kafka_key",       StringType(),    True),
    StructField("raw_json_value",  StringType(),    True),
    StructField("kafka_topic",     StringType(),    True),
    StructField("kafka_partition", IntegerType(),   True),
    StructField("kafka_offset",    LongType(),      True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("_landed_at",      TimestampType(), True),
])

KAFKA_TOPICS = [
    ("brz_kafka_online_orders", "online_orders",    "Raw real-time online order events landed from Confluent Kafka to ADLS"),
    ("brz_kafka_inventory",     "inventory_events", "Raw real-time inventory & restock events landed from Confluent Kafka to ADLS"),
]

# COMMAND ----------

def register_kafka_bronze_table(table_name: str, topic_name: str, comment: str):
    source_path = f"{LANDING_KAFKA_BASE}/{topic_name}/"

    def _ingest_kafka_topic():
        return (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.rescuedDataColumn", "_rescued_data")
            .schema(KAFKA_ENVELOPE_SCHEMA)
            .load(source_path)
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_source_system", F.lit("confluent_kafka_adls"))
            .withColumn("_batch_id", F.lit(BATCH_ID))
        )

    # Set unique function names BEFORE dp.table wraps it (matches bronze_batch)
    fn_name = f"ingest_{table_name}"
    _ingest_kafka_topic.__name__ = fn_name
    _ingest_kafka_topic.__qualname__ = fn_name

    dp.table(
        name=f"{BRONZE_SCHEMA}.{table_name}",
        comment=comment,
        table_properties={
            "quality": "bronze",
            "delta.enableRowTracking": "true",
        },
    )(_ingest_kafka_topic)


for tbl_name, topic, desc in KAFKA_TOPICS:
    register_kafka_bronze_table(tbl_name, topic, desc)

# COMMAND ----------

