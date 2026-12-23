-- Databricks notebook source
-- Maven Market | DEV governance evidence
-- Follow sales from Bronze to Silver, Gold and the semantic view.
SELECT source_table_full_name AS upstream,
       target_table_full_name AS downstream,
       MAX(event_time) AS last_seen
FROM system.access.table_lineage
WHERE event_date >= current_date() - 30
  AND workspace_id = '7405609867279175'
  AND source_table_full_name IN (
    'maven_dev.bronze.brz_pos_transactions',
    'maven_dev.silver.silver_transactions',
    'maven_dev.gold.fact_sales')
  AND target_table_full_name IN (
    'maven_dev.silver.silver_transactions',
    'maven_dev.gold.fact_sales',
    'maven_dev.semantic.sales_transactions')
GROUP BY source_table_full_name, target_table_full_name
ORDER BY upstream;

-- COMMAND ----------

-- Find dashboards that actually read sales data.
-- Match the ID to the dashboard URL. No rows means dashboard evidence is pending.
SELECT source_table_full_name AS sales_source,
       entity_id AS dashboard_id,
       MAX(event_time) AS last_read
FROM system.access.table_lineage
WHERE event_date >= current_date() - 30
  AND workspace_id = '7405609867279175'
  AND entity_type IN ('DASHBOARD_V3', 'DBSQL_DASHBOARD')
  AND entity_id IS NOT NULL
  AND source_table_full_name IN (
    'maven_dev.gold.fact_sales',
    'maven_dev.semantic.sales_transactions')
GROUP BY source_table_full_name, entity_id
ORDER BY last_read DESC;

-- COMMAND ----------

--  Column lineage for the Gold sales fact.
SELECT DISTINCT source_table_full_name AS source_table,
       source_column_name AS source_column,
       target_column_name AS sales_column
FROM system.access.column_lineage
WHERE event_date >= current_date() - 30
  AND workspace_id = '7405609867279175'
  AND target_table_full_name = 'maven_dev.gold.fact_sales'
ORDER BY sales_column, source_table;

-- COMMAND ----------

-- Latest access and change events by action and status.
-- Redact user identities before sharing screenshots outside the team.
SELECT event_time, user_identity.email AS principal, action_name,
       COALESCE(request_params['full_name_arg'], request_params['table_full_name'],
                request_params['name']) AS object_name,
       response.status_code AS status_code
FROM system.access.audit
WHERE event_date >= current_date() - 7
  AND workspace_id = '7405609867279175'
  AND service_name = 'unityCatalog'
  AND LOWER(TO_JSON(request_params)) LIKE '%maven_dev%'
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY action_name, response.status_code ORDER BY event_time DESC
) = 1
ORDER BY event_time DESC;
