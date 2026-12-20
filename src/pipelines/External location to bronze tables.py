# Databricks notebook source
# MAGIC %sql
# MAGIC -- 1. Verify you have CREATE MANAGED STORAGE on your External Location covering the ADLS container
# MAGIC SHOW EXTERNAL LOCATIONS;

# COMMAND ----------

# 2. Parameterize Bronze schema managed storage location for dev / test / prod isolation
dbutils.widgets.dropdown("env", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("storage_account", "adlscap", "ADLS Storage Account")
dbutils.widgets.text("container", "capstone", "ADLS Container")

ENV = dbutils.widgets.get("env").strip().lower()
assert ENV in {"dev", "test", "prod"}, f"Invalid env '{ENV}'. Must be dev, test, or prod."

STORAGE_ACCOUNT = dbutils.widgets.get("storage_account").strip()
CONTAINER       = dbutils.widgets.get("container").strip()

CATALOG_NAME            = f"maven_{ENV}"
BRONZE_MANAGED_LOCATION = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/bronze/{ENV}/"

# Creates the Bronze schema bound to the environment-specific ADLS managed location
# (Tables created inside it use standardized brz_* names such as brz_mongo_customers / brz_mongo_products)
spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.bronze "
    f"MANAGED LOCATION '{BRONZE_MANAGED_LOCATION}' "
    f"COMMENT 'Maven Market Bronze Layer ({ENV}) - Append-only raw Delta tables'"
)

# 3. Confirm Storage Root points to BRONZE_MANAGED_LOCATION
display(spark.sql(f"DESCRIBE SCHEMA EXTENDED {CATALOG_NAME}.bronze"))

# COMMAND ----------

