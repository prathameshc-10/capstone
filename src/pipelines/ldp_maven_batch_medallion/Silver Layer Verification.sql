-- Databricks notebook source
-- DBTITLE 1,Header vs line reconciliation
-- ============================================================================
-- CELL 1: ALL 5 SILVER QUARANTINE TABLES & REASON CODES (M-30, M-44, M-130)
-- Proves all 29 batch + streaming seeded garbage modes are caught with 0 silent loss
-- ============================================================================
SELECT '1_batch_transactions' AS feed, quarantine_reason, COUNT(*) AS rejected_rows
FROM maven_dev.silver.silver_quarantine_transactions
GROUP BY quarantine_reason
UNION ALL
SELECT '2_batch_returns', quarantine_reason, COUNT(*)
FROM maven_dev.silver.silver_quarantine_returns
GROUP BY quarantine_reason
UNION ALL
SELECT '3_batch_order_amendments', quarantine_reason, COUNT(*)
FROM maven_dev.silver.silver_quarantine_order_amendments
GROUP BY quarantine_reason
UNION ALL
SELECT '4_stream_online_orders', quarantine_reason, COUNT(*)
FROM maven_dev.silver.silver_quarantine_streaming_orders
GROUP BY quarantine_reason
UNION ALL
SELECT '5_stream_inventory_events', quarantine_reason, COUNT(*)
FROM maven_dev.silver.silver_quarantine_inventory_events
GROUP BY quarantine_reason
ORDER BY feed, rejected_rows DESC;

-- COMMAND ----------

-- ============================================================================
-- CELL 2: STREAMING DEDUP (M-28), SCHEMA REGISTRY (M-126) & EXPLODE RECONCILIATION (M-131)
-- ============================================================================
-- 2A. Candidate schema_of_json vs Explicit Production Schema (M-126)
SELECT * FROM maven_dev.silver.silver_json_schema_registry;

-- 2B. Zero Duplicate Event IDs + Zero Pre/Post-Explode Variance (M-28, M-131)
WITH line_totals AS (
  SELECT
    event_id,
    COUNT(*) AS line_count,
    SUM(quantity) AS sum_line_qty,
    ROUND(SUM(line_gross_amount), 2) AS sum_line_gross
  FROM maven_dev.silver.silver_order_lines
  GROUP BY event_id
)
SELECT
  COUNT(*) AS total_valid_orders,
  COUNT(*) - COUNT(DISTINCT h.event_id) AS duplicate_order_event_ids,
  (SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM maven_dev.silver.silver_inventory_events) AS duplicate_inventory_event_ids,
  SUM(CASE WHEN h.order_total_qty != COALESCE(l.sum_line_qty, 0) THEN 1 ELSE 0 END) AS qty_mismatch_orders,
  SUM(CASE WHEN ABS(h.order_gross_amount - COALESCE(l.sum_line_gross, 0.0)) >= 0.01 THEN 1 ELSE 0 END) AS gross_amount_mismatch_orders,
  ROUND(SUM(h.order_gross_amount) - SUM(COALESCE(l.sum_line_gross, 0.0)), 2) AS total_revenue_variance
FROM maven_dev.silver.silver_order_headers h
LEFT JOIN line_totals l ON h.event_id = l.event_id;

-- COMMAND ----------

-- ============================================================================
-- CELL 3: BATCH REFERENTIAL INTEGRITY (M-41) & SCD TYPE 2 HISTORY (M-48, M-49)
-- ============================================================================
SELECT
  customer_id,
  member_card,
  customer_city,
  customer_country,
  __START_AT AS effective_from,
  __END_AT AS effective_to,
  (__END_AT IS NULL) AS is_current
FROM maven_dev.silver.silver_customers_scd2
WHERE customer_id IN (
  SELECT customer_id
  FROM maven_dev.silver.silver_customers_scd2
  GROUP BY customer_id
  HAVING COUNT(*) >= 3
  ORDER BY customer_id
  LIMIT 3
)
ORDER BY customer_id, __START_AT;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC import json
-- MAGIC import urllib.parse
-- MAGIC from datetime import datetime, timezone
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC ENV = "dev"
-- MAGIC CATALOG = f"maven_{ENV}"
-- MAGIC spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.operations")
-- MAGIC
-- MAGIC # 1. Auto-detect exact ADLS landing directories from Bronze _source_file metadata
-- MAGIC mongo_src = urllib.parse.unquote(
-- MAGIC     spark.table(f"{CATALOG}.bronze.brz_mongo_customers").select("_source_file").limit(1).collect()[0][0]
-- MAGIC )
-- MAGIC mongo_cust_dir = mongo_src.split("/customers/")[0] + "/customers"
-- MAGIC
-- MAGIC amd_src = urllib.parse.unquote(
-- MAGIC     spark.table(f"{CATALOG}.bronze.brz_order_amendments").select("_source_file").limit(1).collect()[0][0]
-- MAGIC )
-- MAGIC amd_dir = amd_src.rsplit("/", 1)[0]
-- MAGIC
-- MAGIC # 2. Pick two multi-version SCD2 customers for M-50 (repeat) & A-52 (late out-of-order)
-- MAGIC cids = [
-- MAGIC     int(r["customer_id"])
-- MAGIC     for r in spark.sql(f"""
-- MAGIC         SELECT customer_id, COUNT(*) AS cnt
-- MAGIC         FROM {CATALOG}.silver.silver_customers_scd2
-- MAGIC         GROUP BY customer_id
-- MAGIC         ORDER BY cnt DESC, customer_id ASC
-- MAGIC         LIMIT 2
-- MAGIC     """).collect()
-- MAGIC ]
-- MAGIC cid_repeat, cid_late = cids[0], cids[1]
-- MAGIC
-- MAGIC pre_repeat_cnt = spark.table(f"{CATALOG}.silver.silver_customers_scd2").filter(F.col("customer_id") == cid_repeat).count()
-- MAGIC pre_late_cnt = spark.table(f"{CATALOG}.silver.silver_customers_scd2").filter(F.col("customer_id") == cid_late).count()
-- MAGIC
-- MAGIC meta_cols = {"_ingested_at", "_source_file", "_source_system", "_batch_id", "_rescued_data"}
-- MAGIC
-- MAGIC def latest_bronze_customer_doc(cid: int) -> dict:
-- MAGIC     row = (
-- MAGIC         spark.table(f"{CATALOG}.bronze.brz_mongo_customers")
-- MAGIC         .filter(F.col("customer_id") == cid)
-- MAGIC         .orderBy(F.col("updated_at").desc())
-- MAGIC         .limit(1)
-- MAGIC         .collect()[0]
-- MAGIC         .asDict()
-- MAGIC     )
-- MAGIC     return {k: v for k, v in row.items() if k not in meta_cols}
-- MAGIC
-- MAGIC # M-50: Exact repeat business attributes with a new extraction timestamp
-- MAGIC doc_repeat = latest_bronze_customer_doc(cid_repeat)
-- MAGIC doc_repeat["updated_at"] = "2026-06-15T00:00:00+00:00"
-- MAGIC
-- MAGIC # A-52: Out-of-order historical update backdated between V2 (2025-03-01) and V3 (2026-02-01)
-- MAGIC doc_late = latest_bronze_customer_doc(cid_late)
-- MAGIC doc_late["customer_city"] = "Chicago_Late_CDC"
-- MAGIC doc_late["updated_at"] = "2025-09-15T00:00:00+00:00"
-- MAGIC
-- MAGIC cdc_drill_path = f"{mongo_cust_dir}/batch_m50_a52_drill/part-00000.json"
-- MAGIC cdc_payload = json.dumps(doc_repeat, default=str) + "\n" + json.dumps(doc_late, default=str) + "\n"
-- MAGIC dbutils.fs.put(cdc_drill_path, cdc_payload, overwrite=True)
-- MAGIC
-- MAGIC # 3. M-130: Remediate a real quarantined JSON amendment + add new optional field
-- MAGIC quar_row = (
-- MAGIC     spark.table(f"{CATALOG}.silver.silver_quarantine_order_amendments")
-- MAGIC     .filter(F.col("amendment_id").isNotNull())
-- MAGIC     .select("amendment_id", "order_id", "quarantine_reason")
-- MAGIC     .limit(1)
-- MAGIC     .collect()[0]
-- MAGIC )
-- MAGIC valid_store = spark.table(f"{CATALOG}.silver.silver_stores").select("store_id", "region_id", "store_country").limit(1).collect()[0]
-- MAGIC valid_prod = spark.table(f"{CATALOG}.silver.silver_products").select("product_id").limit(1).collect()[0]
-- MAGIC
-- MAGIC repaired_amendment = {
-- MAGIC     "amendment_id": quar_row["amendment_id"],
-- MAGIC     "order_id": quar_row["order_id"] or "ORD-REPROC-130",
-- MAGIC     "event_timestamp": datetime.now(timezone.utc).isoformat(),
-- MAGIC     "amendment_type": "QTY_UPDATE",
-- MAGIC     "amendment_reason": f"Remediated from {quar_row['quarantine_reason']}",
-- MAGIC     "customer_id": cid_repeat,
-- MAGIC     "store_id": int(valid_store["store_id"]),
-- MAGIC     "region_id": int(valid_store["region_id"]),
-- MAGIC     "region": str(valid_store["store_country"]),
-- MAGIC     "promo_id": None,
-- MAGIC     "promo_code": None,
-- MAGIC     "amended_items": [{
-- MAGIC         "product_id": int(valid_prod["product_id"]),
-- MAGIC         "old_quantity": 1,
-- MAGIC         "new_quantity": 2,
-- MAGIC         "unit_price": 4.50,
-- MAGIC         "line_adjustment_amount": 4.50,
-- MAGIC     }],
-- MAGIC     "total_adjustment_amount": 4.50,
-- MAGIC     "currency": "USD",
-- MAGIC     "requested_by": "DATA_STEWARD_REPROCESS",
-- MAGIC     "status": "APPROVED",
-- MAGIC     "remediation_ticket": "INC-M130-REPROCESSED",  # Additive schema evolution column
-- MAGIC }
-- MAGIC
-- MAGIC reproc_path = f"{amd_dir}/order_amendments_reprocessed_m130.json"
-- MAGIC dbutils.fs.put(reproc_path, json.dumps(repaired_amendment) + "\n", overwrite=True)
-- MAGIC
-- MAGIC # Persist target IDs so Cell 5 verifies automatically
-- MAGIC spark.createDataFrame(
-- MAGIC     [(cid_repeat, pre_repeat_cnt, cid_late, pre_late_cnt, quar_row["amendment_id"], quar_row["quarantine_reason"])],
-- MAGIC     ["cid_repeat", "pre_repeat_cnt", "cid_late", "pre_late_cnt", "repaired_amendment_id", "original_quarantine_reason"],
-- MAGIC ).write.mode("overwrite").saveAsTable(f"{CATALOG}.operations.ops_silver_drill_targets")
-- MAGIC
-- MAGIC print(f"Landed M-50/A-52 CDC drill -> {cdc_drill_path}")
-- MAGIC print(f"Landed M-130 reprocessed JSON -> {reproc_path}")
-- MAGIC print("NEXT: Click 'Start' (incremental run, NOT Full Refresh) on ldp_maven_batch_medallion, then run Cell 5!")

-- COMMAND ----------

-- MAGIC %python
-- MAGIC import json, urllib.parse
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC CATALOG = "maven_dev"
-- MAGIC
-- MAGIC # Check current columns in Bronze and Silver
-- MAGIC brz_cols = spark.table(f"{CATALOG}.bronze.brz_order_amendments").columns
-- MAGIC slv_cols = spark.table(f"{CATALOG}.silver.silver_order_amendments").columns
-- MAGIC print("In Bronze:", "remediation_ticket" in brz_cols)
-- MAGIC print("In Silver:", "remediation_ticket" in slv_cols)
-- MAGIC
-- MAGIC # Ensure the reprocessed file is in the LATEST ingested directory
-- MAGIC latest_src = urllib.parse.unquote(
-- MAGIC     spark.table(f"{CATALOG}.bronze.brz_order_amendments")
-- MAGIC     .orderBy(F.col("_ingested_at").desc())
-- MAGIC     .select("_source_file")
-- MAGIC     .limit(1)
-- MAGIC     .collect()[0][0]
-- MAGIC )
-- MAGIC latest_amd_dir = latest_src.rsplit("/", 1)[0]
-- MAGIC print("Active Bronze folder:", latest_amd_dir)
-- MAGIC
-- MAGIC existing_files = [f.name for f in dbutils.fs.ls(latest_amd_dir)]
-- MAGIC if "order_amendments_reprocessed_m130.json" not in existing_files:
-- MAGIC     t = spark.table(f"{CATALOG}.operations.ops_silver_drill_targets").collect()[0]
-- MAGIC     valid_store = spark.table(f"{CATALOG}.silver.silver_stores").select("store_id", "region_id", "store_country").limit(1).collect()[0]
-- MAGIC     valid_prod = spark.table(f"{CATALOG}.silver.silver_products").select("product_id").limit(1).collect()[0]
-- MAGIC     payload = {
-- MAGIC         "amendment_id": t["repaired_amendment_id"],
-- MAGIC         "order_id": "ORD-REPROC-130",
-- MAGIC         "event_timestamp": "2026-12-01T10:00:00+00:00",
-- MAGIC         "amendment_type": "QTY_UPDATE",
-- MAGIC         "amendment_reason": f"Remediated from {t['original_quarantine_reason']}",
-- MAGIC         "customer_id": int(t["cid_repeat"]),
-- MAGIC         "store_id": int(valid_store["store_id"]),
-- MAGIC         "region_id": int(valid_store["region_id"]),
-- MAGIC         "region": str(valid_store["store_country"]),
-- MAGIC         "promo_id": None,
-- MAGIC         "promo_code": None,
-- MAGIC         "amended_items": [{
-- MAGIC             "product_id": int(valid_prod["product_id"]),
-- MAGIC             "old_quantity": 1,
-- MAGIC             "new_quantity": 2,
-- MAGIC             "unit_price": 4.50,
-- MAGIC             "line_adjustment_amount": 4.50,
-- MAGIC         }],
-- MAGIC         "total_adjustment_amount": 4.50,
-- MAGIC         "currency": "USD",
-- MAGIC         "requested_by": "DATA_STEWARD_REPROCESS",
-- MAGIC         "status": "APPROVED",
-- MAGIC         "remediation_ticket": "INC-M130-REPROCESSED",
-- MAGIC     }
-- MAGIC     dbutils.fs.put(f"{latest_amd_dir}/order_amendments_reprocessed_m130.json", json.dumps(payload) + "\n", overwrite=True)
-- MAGIC     print("Copied reprocessed file into active Bronze folder!")
-- MAGIC else:
-- MAGIC     print("Reprocessed file is already in the active Bronze folder.")

-- COMMAND ----------

-- ============================================================================
-- CELL 5: POST-DRILL PROOF FOR M-50, A-52 & M-130
-- ============================================================================
-- 5A. M-50 Proof: Repeat event created ZERO duplicate SCD2 versions (pre_repeat_cnt == post_repeat_cnt)
SELECT
  t.cid_repeat AS customer_id,
  t.pre_repeat_cnt AS versions_before_repeat,
  COUNT(s.customer_id) AS versions_after_repeat,
  CASE WHEN t.pre_repeat_cnt = COUNT(s.customer_id) THEN 'PASS (No Duplicate Version)' ELSE 'FAIL' END AS m50_verdict
FROM maven_dev.operations.ops_silver_drill_targets t
JOIN maven_dev.silver.silver_customers_scd2 s ON s.customer_id = t.cid_repeat
GROUP BY t.cid_repeat, t.pre_repeat_cnt;

-- 5B. A-52 Proof: Out-of-order 2025-09-15 update spliced cleanly between 2025-03-01 and 2026-02-01
SELECT
  s.customer_id,
  s.member_card,
  s.customer_city,
  s.__START_AT AS effective_from,
  s.__END_AT AS effective_to,
  (s.__END_AT IS NULL) AS is_current
FROM maven_dev.silver.silver_customers_scd2 s
JOIN maven_dev.operations.ops_silver_drill_targets t ON s.customer_id = t.cid_late
ORDER BY s.__START_AT;

-- 5C. M-130 Proof: Quarantined amendment repaired & ingested into Silver WITH additive column 'remediation_ticket'
SELECT
  s.amendment_id,
  t.original_quarantine_reason,
  s.amendment_type,
  s.status,
  s.requested_by,
  s.remediation_ticket,
  s.total_adjustment_amount
FROM maven_dev.silver.silver_order_amendments s
JOIN maven_dev.operations.ops_silver_drill_targets t ON s.amendment_id = t.repaired_amendment_id;