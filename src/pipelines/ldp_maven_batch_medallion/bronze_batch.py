# Databricks notebook source
# ==============================================================================
# Cell 1: Pipeline Configuration, ADLS Landing Root & Audit Metadata Helper
# ==============================================================================
import uuid
from pyspark import pipelines as dp
from pyspark.sql import DataFrame, functions as F

# Environment-parameterized paths (set in Pipeline Settings -> Configuration / DABs)
ENV             = spark.conf.get("maven.env", "dev").strip().lower()
assert ENV in {"dev", "test", "prod"}, f"Invalid maven.env '{ENV}'. Must be dev, test, or prod."

STORAGE_ACCOUNT = spark.conf.get("maven.storage_account", "adlscap1").strip()
CONTAINER       = spark.conf.get("maven.container", "capstone").strip()
BRONZE_SCHEMA   = spark.conf.get("bronze_schema", "bronze").strip()
BATCH_ID        = spark.conf.get("maven.batch_id", str(uuid.uuid4())).strip()

# Base landing zone path: capstone/{env}/landing
LANDING_BASE = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{ENV}/landing"


def with_bronze_metadata(df: DataFrame, source_system: str) -> DataFrame:
    """Attach standardized Bronze audit metadata (M-15) to every Auto Loader stream."""
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_source_system", F.lit(source_system))
          .withColumn("_batch_id", F.lit(BATCH_ID))
    )

# COMMAND ----------

# ==============================================================================
# Cell 2: Unified Config-Driven Auto Loader Registry (7 CSV + 3 JSON = 10 Tables)
# ==============================================================================
# Tuple format:
#   (table_name, rel_path_under_landing, file_format, source_system, comment, schema_hints)
BRONZE_FILE_ENTITIES = [
    # --- Original Provided Raw CSV Sources (2) ---
    (
        "brz_stores",
        "raw/stores",
        "csv",
        "adls_csv",
        "Raw store master CSV",
        None,
    ),
    (
        "brz_regions",
        "raw/regions",
        "csv",
        "adls_csv",
        "Raw sales region hierarchy CSV",
        None,
    ),
    # --- Synthetic ADLS CSV Sources (5) ---
    (
        "brz_pos_transactions",
        "synthetic/csv/transactions",
        "csv",
        "adls_csv",
        "Raw POS sales transactions (2024-2026 CSVs; type-mismatched garbage captured in _rescued_data)",
        "transaction_date STRING, stock_date STRING, product_id INT, customer_id INT, store_id INT, quantity INT",
    ),
    (
        "brz_returns",
        "synthetic/csv/returns",
        "csv",
        "adls_csv",
        "Raw product returns (2024-2026 CSV; type-mismatched garbage captured in _rescued_data)",
        "return_date STRING, product_id INT, store_id INT, quantity INT",
    ),
    (
        "brz_calendar",
        "synthetic/csv/calendar",
        "csv",
        "adls_csv",
        "Raw calendar dates CSV (2024-2026)",
        "date STRING",
    ),
    (
        "brz_promotions",
        "synthetic/csv/promotions",
        "csv",
        "adls_csv",
        "Raw promotional campaigns CSV (2024-2026)",
        None,
    ),
    (
        "brz_products_family_map",
        "synthetic/csv/products_family_map",
        "csv",
        "adls_csv",
        "Raw product taxonomy & family mapping CSV",
        None,
    ),
    # --- Synthetic ADLS Batch JSON Source (1) ---
    (
        "brz_order_amendments",
        "synthetic/json/order_amendments",
        "json",
        "adls_json",
        "Raw order amendments NDJSON (malformed & type-mismatched rows captured in _rescued_data for Silver quarantine)",
        """
        customer_id INT,
        store_id INT,
        region_id INT,
        total_adjustment_amount DOUBLE,
        amended_items ARRAY<STRUCT<
            product_id: INT,
            old_quantity: INT,
            new_quantity: INT,
            unit_price: DOUBLE,
            line_adjustment_amount: DOUBLE
        >>
        """,
    ),
    # --- Landed MongoDB Atlas JSON Sources (2) ---
    (
        "brz_mongo_customers",
        "mongodb/customers",
        "json",
        "mongodb_atlas_adls",
        "Raw customer master extracts landed from MongoDB Atlas",
        None,
    ),
    (
        "brz_mongo_products",
        "mongodb/products",
        "json",
        "mongodb_atlas_adls",
        "Raw product master extracts landed from MongoDB Atlas",
        None,
    ),
]

# COMMAND ----------

# ==============================================================================
# Cell 3: Register All 10 Bronze Streaming Tables via Auto Loader Factory (A-19)
# ==============================================================================
def register_autoloader_table(
    table_name: str,
    rel_path: str,
    file_format: str,
    source_system: str,
    comment: str,
    schema_hints: str | None = None,
):
    source_path = f"{LANDING_BASE}/{rel_path}/"
    schema_location = f"{LANDING_BASE}/_meta/schemas/{table_name}"
    normalized_hints = " ".join(schema_hints.split()) if schema_hints else None
    target_name = f"{BRONZE_SCHEMA}.{table_name}" if BRONZE_SCHEMA else table_name

    def _ingest_autoloader():
        reader = (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", file_format)
            .option("cloudFiles.schemaLocation", schema_location)
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        )
        if file_format == "csv":
            reader = reader.option("header", "true")
        if normalized_hints:
            reader = reader.option("cloudFiles.schemaHints", normalized_hints)

        return with_bronze_metadata(reader.load(source_path), source_system)

    # Set unique function names on the raw Python function BEFORE dp.table wraps it
    fn_name = f"ingest_{table_name}"
    _ingest_autoloader.__name__ = fn_name
    _ingest_autoloader.__qualname__ = fn_name

    # Apply dp.table as a function call rather than @dp.table decorator syntax
    dp.table(
        name=target_name,
        comment=comment,
        table_properties={
            "quality": "bronze",
            "delta.enableRowTracking": "true",
        },
    )(_ingest_autoloader)


for tbl_name, path_suffix, fmt, src_sys, desc, hints in BRONZE_FILE_ENTITIES:
    register_autoloader_table(tbl_name, path_suffix, fmt, src_sys, desc, hints)
