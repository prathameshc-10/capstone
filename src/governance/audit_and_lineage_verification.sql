-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Unity Catalog Governance Verification: Audit Logs, Lineage & Policy Inventory (`M-71`, `M-72`)
-- MAGIC **Catalog:** `maven_dev` | **Schemas:** `bronze`, `silver`, `gold`, `operations`
-- MAGIC
-- MAGIC This notebook validates:
-- MAGIC 1. **System Audit Logs (`system.access.audit`):** Tracks DDL/DCL governance changes, Gold queries, and blocked access attempts (`M-71`).
-- MAGIC 2. **Table & Column Lineage (`system.access.table_lineage` / `column_lineage`):** Verifies end-to-end medallion flow into `vw_secure_customer_sales` (`M-72`).
-- MAGIC 3. **Active Policy & Tag Inventory (`maven_dev.information_schema`):** Confirms ABAC tags are registered on Gold tables and columns.

-- COMMAND ----------

GRANT USE SCHEMA ON SCHEMA system.access TO `data_engineers`;
GRANT SELECT ON SCHEMA system.access TO `data_engineers`;

-- COMMAND ----------

-- Verify active principal, workspace catalog, and access to system.access tables
SELECT
  current_user()      AS active_user,
  current_timestamp() AS verification_time_utc,
  'maven_dev'         AS target_catalog;

-- COMMAND ----------

-- Captures Unity Catalog grants, policy attachments, and queries on maven_dev (Last 24 Hours)
SELECT
  event_time,
  user_identity.email          AS principal,
  action_name,
  request_params.full_name_arg AS target_object,
  response.status_code         AS status_code
FROM system.access.audit
WHERE event_date >= current_date() - INTERVAL 1 DAY
  AND service_name = 'unityCatalog'
  AND (
    request_params.full_name_arg LIKE 'maven_dev%'
    OR user_identity.email LIKE '%maven%'
  )
ORDER BY event_time DESC
LIMIT 50;

-- COMMAND ----------

-- Verifies upstream and downstream table/view dependencies across maven_dev
SELECT DISTINCT
  source_table_full_name AS upstream_source,
  source_type,
  target_table_full_name AS downstream_target,
  target_type,
  created_by
FROM system.access.table_lineage
WHERE event_date >= current_date() - INTERVAL 7 DAY
  AND (
    target_table_catalog = 'maven_dev'
    OR source_table_catalog = 'maven_dev'
  )
ORDER BY downstream_target, upstream_source;

-- COMMAND ----------

-- Traces column-level lineage into maven_dev.gold tables and dynamic secure view
SELECT DISTINCT
  source_table_full_name AS source_table,
  source_column_name     AS source_column,
  target_table_full_name AS target_table,
  target_column_name     AS target_column
FROM system.access.column_lineage
WHERE event_date >= current_date() - INTERVAL 7 DAY
  AND target_table_catalog = 'maven_dev'
  AND target_table_schema  = 'gold'
ORDER BY target_table, target_column, source_table;

-- COMMAND ----------

-- Confirms table-level and column-level governance tags applied in tags_view_abac
SELECT
  'TABLE_TAG'  AS tag_scope,
  schema_name,
  table_name,
  'N/A'        AS column_name,
  tag_name,
  tag_value
FROM maven_dev.information_schema.table_tags
WHERE catalog_name = 'maven_dev'

UNION ALL

SELECT
  'COLUMN_TAG' AS tag_scope,
  schema_name,
  table_name,
  column_name,
  tag_name,
  tag_value
FROM maven_dev.information_schema.column_tags
WHERE catalog_name = 'maven_dev'
ORDER BY tag_scope, table_name, column_name, tag_name;