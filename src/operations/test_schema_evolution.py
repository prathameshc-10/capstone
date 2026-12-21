# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import csv
import io

dbutils.widgets.dropdown("env", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("storage_account", "adlscap", "ADLS Storage Account")
dbutils.widgets.text("container", "capstone", "ADLS Container")

ENV             = dbutils.widgets.get("env").strip().lower()
STORAGE_ACCOUNT = dbutils.widgets.get("storage_account").strip()
CONTAINER       = dbutils.widgets.get("container").strip()
CATALOG_NAME    = f"maven_{ENV}"

PROMO_DIR   = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/landing/{ENV}/raw/csv/promotions"
TARGET_PATH = f"{PROMO_DIR}/MavenMarket_Promotions_v2.csv"

fieldnames = [
    "promo_id", "promo_code", "promo_name", "promo_type",
    "discount_pct", "min_order_amount", "applicable_region",
    "start_date", "end_date", "is_active",
    "campaign_channel",  # New column to trigger Auto Loader addNewColumns
]

new_rows = [
    {
        "promo_id": "PROMO_011",
        "promo_code": "APPONLY15",
        "promo_name": "Mobile App Exclusive 15%",
        "promo_type": "PERCENTAGE",
        "discount_pct": 15.0,
        "min_order_amount": 25.0,
        "applicable_region": "ALL",
        "start_date": "2026-01-01",
        "end_date": "2026-12-31",
        "is_active": True,
        "campaign_channel": "Mobile App",
    },
    {
        "promo_id": "PROMO_012",
        "promo_code": "EMAIL20",
        "promo_name": "VIP Newsletter 20% Off",
        "promo_type": "PERCENTAGE",
        "discount_pct": 20.0,
        "min_order_amount": 40.0,
        "applicable_region": "USA",
        "start_date": "2026-01-01",
        "end_date": "2026-12-31",
        "is_active": True,
        "campaign_channel": "Email",
    },
]

buf = io.StringIO()
writer = csv.DictWriter(buf, fieldnames=fieldnames)
writer.writeheader()
writer.writerows(new_rows)

dbutils.fs.put(TARGET_PATH, buf.getvalue(), overwrite=True)
display(dbutils.fs.ls(PROMO_DIR))

# COMMAND ----------

display(spark.sql(f"DESCRIBE TABLE {CATALOG_NAME}.bronze.brz_promotions"))

display(spark.sql(f"""
    SELECT
        promo_id,
        promo_code,
        -- campaign_channel,
        _source_file,
        _ingested_at
    FROM {CATALOG_NAME}.bronze.brz_promotions
    ORDER BY promo_id
"""))

# COMMAND ----------

# Run this only when you want to remove the v2 test file before re-demonstrating M-16
# (Pair with a Full Refresh on ldp_maven_batch_medallion to revert brz_promotions back to 10 columns)
dbutils.fs.rm(TARGET_PATH, recurse=False)
display(dbutils.fs.ls(PROMO_DIR))

# COMMAND ----------


