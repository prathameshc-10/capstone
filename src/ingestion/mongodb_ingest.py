# Databricks notebook source
# MAGIC %md
# MAGIC ### MongoDB Atlas Master-Data Ingestion (`customers` & `products`)
# MAGIC **Ingestion Strategy Rationale (M-23 / A-24):**
# MAGIC * **`customers` — Incremental Watermark (`updated_at`):** Higher-volume master entity (~10k+ records) experiencing frequent profile, loyalty card, and city/region changes that feed downstream Silver SCD Type 2 (`silver_customers_scd2`). Queries only documents where `updated_at > last_watermark_utc` across governed Bronze and landed ADLS batches.
# MAGIC * **`products` — Full Snapshot:** Compact, low-volatility reference catalog (~1,560 SKUs) where a full extract completes in seconds and guarantees complete price/cost synchronization on every batch run.

# COMMAND ----------

# ==============================================================================
# Cell 1: Environment Widgets, ADLS Landing Paths & Key Vault Secret
# ==============================================================================
from datetime import datetime, timedelta, timezone
import json
from pymongo import MongoClient
from pyspark.sql import functions as F

dbutils.widgets.dropdown("env", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("storage_account", "adlscap1", "ADLS Storage Account")
dbutils.widgets.text("container", "capstone", "ADLS Container")
dbutils.widgets.text("secret_scope", "maven_cap", "Key Vault Secret Scope")
dbutils.widgets.text("mongo_db", "maven_market", "MongoDB Database")
dbutils.widgets.text("lookback_minutes", "0", "Watermark Lookback Minutes (0 = strict)")

ENV              = dbutils.widgets.get("env").strip().lower()
assert ENV in {"dev", "test", "prod"}, f"Invalid env '{ENV}'. Must be dev, test, or prod."

STORAGE_ACCOUNT  = dbutils.widgets.get("storage_account").strip()
CONTAINER        = dbutils.widgets.get("container").strip()
SECRET_SCOPE     = dbutils.widgets.get("secret_scope").strip()
MONGO_DB         = dbutils.widgets.get("mongo_db").strip()
LOOKBACK_MINUTES = int(dbutils.widgets.get("lookback_minutes").strip() or "0")

CATALOG_NAME      = f"maven_{ENV}"
BRONZE_SCHEMA     = "bronze"
ADLS_LANDING_BASE = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{ENV}/landing/mongodb"

MONGO_URI = dbutils.secrets.get(scope=SECRET_SCOPE, key="mongodb-atlas-uri")

print(
    f"Configured ENV={ENV} | Catalog={CATALOG_NAME} | Target={ADLS_LANDING_BASE} "
    f"| Lookback={LOOKBACK_MINUTES}m"
)

# COMMAND ----------

# ==============================================================================
# Cell 2: Watermark Lookup & Schema-Safe NDJSON Landing Helpers
# ==============================================================================
def get_last_watermark_utc(bronze_table: str, raw_dir: str, watermark_col: str = "updated_at"):
    """
    Returns the latest UTC watermark across BOTH the governed Bronze Delta table
    and any already-landed ADLS batch_* folders not yet ingested by DLT.
    """
    candidate_us = []

    # 1. Check governed Bronze Delta table
    full_table = f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{bronze_table}"
    if spark.catalog.tableExists(full_table):
        df_brz = spark.table(full_table)
        if watermark_col in df_brz.columns:
            max_us = df_brz.agg(
                F.max(F.unix_micros(F.col(watermark_col).cast("timestamp"))).alias("m")
            ).collect()[0]["m"]
            if max_us is not None:
                candidate_us.append(max_us)

    # 2. Fallback: check already-landed NDJSON batches in ADLS
    try:
        batches = [f.path for f in dbutils.fs.ls(raw_dir) if f.name.startswith("batch_")]
        if batches:
            df_landed = spark.read.json(batches)
            if watermark_col in df_landed.columns:
                max_us = df_landed.agg(
                    F.max(F.unix_micros(F.col(watermark_col).cast("timestamp"))).alias("m")
                ).collect()[0]["m"]
                if max_us is not None:
                    candidate_us.append(max_us)
    except Exception:
        pass  # raw_dir does not exist yet on initial run

    if candidate_us:
        return datetime.fromtimestamp(max(candidate_us) / 1_000_000, tz=timezone.utc)
    return None


def write_ndjson_batch(docs: list, batch_path: str):
    """
    Writes MongoDB documents as NDJSON via Spark text writer.
    Avoids Pandas CANNOT_DETERMINE_TYPE errors on small/1-row incremental deltas
    and works on Serverless, Shared, and Dedicated compute without RDDs.
    """
    ndjson_rows = []
    for doc in docs:
        doc_copy = dict(doc)
        if "_id" in doc_copy:
            doc_copy["_id"] = str(doc_copy["_id"])
        ndjson_rows.append((json.dumps(doc_copy, default=str),))

    df_ndjson = spark.createDataFrame(ndjson_rows, ["value"])
    df_ndjson.coalesce(1).write.mode("overwrite").text(batch_path)


def land_mongo_collection(
    db,
    run_ts: str,
    collection_name: str,
    bronze_table: str,
    incremental: bool = False,
    watermark_col: str = "updated_at",
):
    raw_dir = f"{ADLS_LANDING_BASE}/{collection_name}"
    query_filter = {}

    if incremental:
        last_wm_utc = get_last_watermark_utc(bronze_table, raw_dir, watermark_col)
        if last_wm_utc is not None:
            effective_wm = (
                last_wm_utc - timedelta(minutes=LOOKBACK_MINUTES)
                if LOOKBACK_MINUTES > 0
                else last_wm_utc
            )
            wm_iso = effective_wm.isoformat()  # Preserves '+00:00' UTC offset
            query_filter = {watermark_col: {"$gt": wm_iso}}
            print(f"[{collection_name}] Incremental extract where {watermark_col} > {wm_iso}")
        else:
            print(f"[{collection_name}] No existing watermark found; running initial full extract.")
    else:
        print(f"[{collection_name}] Running full snapshot extract.")

    docs = list(db[collection_name].find(query_filter))
    if not docs:
        print(f"[{collection_name}] No new or updated documents to land.")
        return 0

    batch_path = f"{raw_dir}/batch_{run_ts}"
    write_ndjson_batch(docs, batch_path)
    print(f"[{collection_name}] Landed {len(docs)} documents -> {batch_path}")
    return len(docs)

# COMMAND ----------

# ==============================================================================
# Cell 3: Execute MongoDB Atlas Extract
# ==============================================================================
RUN_TS = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
client = MongoClient(MONGO_URI)
db = client[MONGO_DB]

try:
    # Customers: incremental via updated_at (A-24) | Products: full snapshot (M-23)
    cust_cnt = land_mongo_collection(db, RUN_TS, "customers", "brz_mongo_customers", incremental=True)
    prod_cnt = land_mongo_collection(db, RUN_TS, "products",  "brz_mongo_products",  incremental=False)
    print(f"MongoDB extract complete (Run={RUN_TS}) | customers={cust_cnt} | products={prod_cnt}")
finally:
    client.close()

# COMMAND ----------


