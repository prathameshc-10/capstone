# Databricks notebook source
# MAGIC %sql
# MAGIC use catalog maven_dev;

# COMMAND ----------

# MAGIC %sql
# MAGIC use database bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'brz_pos_transactions' AS tbl, COUNT(*) AS rescued_rows FROM maven_dev.bronze.brz_pos_transactions WHERE _rescued_data IS NOT NULL
# MAGIC UNION ALL
# MAGIC SELECT 'brz_returns',                 COUNT(*)                 FROM maven_dev.bronze.brz_returns          WHERE _rescued_data IS NOT NULL
# MAGIC UNION ALL
# MAGIC SELECT 'brz_order_amendments',        COUNT(*)                 FROM maven_dev.bronze.brz_order_amendments WHERE _rescued_data IS NOT NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   'brz_pos_transactions'      AS table_name,
# MAGIC   COUNT(*)                    AS total_rows,
# MAGIC   COUNT(DISTINCT _source_file) AS distinct_files,
# MAGIC   COUNT(DISTINCT _batch_id)   AS distinct_batches,
# MAGIC   MAX(_ingested_at)           AS latest_ingested_at
# MAGIC FROM maven_dev.bronze.brz_pos_transactions
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   'brz_returns',
# MAGIC   COUNT(*),
# MAGIC   COUNT(DISTINCT _source_file),
# MAGIC   COUNT(DISTINCT _batch_id),
# MAGIC   MAX(_ingested_at)
# MAGIC FROM maven_dev.bronze.brz_returns;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY maven_dev.bronze.brz_pos_transactions LIMIT 5;

# COMMAND ----------

