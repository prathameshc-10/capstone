-- Databricks notebook source
-- M-73 | Customer PII classification
-- Tags describe data. The masks and row filters in rls_and_masking.sql enforce access.

-- dim_customer
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN customer_name SET TAGS ('sensitivity' = 'pii', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN first_name SET TAGS ('sensitivity' = 'pii', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN last_name SET TAGS ('sensitivity' = 'pii', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN phone SET TAGS ('sensitivity' = 'pii', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN email SET TAGS ('sensitivity' = 'pii', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN customer_address SET TAGS ('sensitivity' = 'pii', 'classification' = 'confidential');

-- COMMAND ----------

-- M-73 | Financial and payment classification

-- dim_product
ALTER MATERIALIZED VIEW maven_dev.gold.dim_product
  ALTER COLUMN product_cost SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');

-- fact_sales
ALTER MATERIALIZED VIEW maven_dev.gold.fact_sales
  ALTER COLUMN total_cost SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.fact_sales
  ALTER COLUMN unit_cost SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.fact_sales
  ALTER COLUMN profit SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.fact_sales
  ALTER COLUMN profit_margin_pct SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');

-- gold_revenue_by_region
ALTER MATERIALIZED VIEW maven_dev.gold.gold_revenue_by_region
  ALTER COLUMN total_cost SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.gold_revenue_by_region
  ALTER COLUMN total_profit SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.gold_revenue_by_region
  ALTER COLUMN profit_margin_pct SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');

-- gold_profit_by_category
ALTER MATERIALIZED VIEW maven_dev.gold.gold_profit_by_category
  ALTER COLUMN total_cost SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.gold_profit_by_category
  ALTER COLUMN total_profit SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.gold_profit_by_category
  ALTER COLUMN profit_margin_pct SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');

-- fact_online_orders
ALTER STREAMING TABLE maven_dev.gold.fact_online_orders
  ALTER COLUMN payment_method SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');
ALTER STREAMING TABLE maven_dev.gold.fact_online_orders
  ALTER COLUMN payment_currency SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');
ALTER STREAMING TABLE maven_dev.gold.fact_online_orders
  ALTER COLUMN order_gross_amount SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');

-- gold_realtime_order_metrics
ALTER MATERIALIZED VIEW maven_dev.gold.gold_realtime_order_metrics
  ALTER COLUMN payment_method SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');
ALTER MATERIALIZED VIEW maven_dev.gold.gold_realtime_order_metrics
  ALTER COLUMN payment_currency SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');

-- fact_order_amendments
ALTER MATERIALIZED VIEW maven_dev.gold.fact_order_amendments
  ALTER COLUMN currency SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');

-- COMMAND ----------

-- A-75 | Secure customer sales
-- Requires the Gold row filters and column masks. This cell grants no access.
-- Join the customer version referenced by the sale.
CREATE OR REPLACE VIEW maven_dev.gold.vw_secure_customer_sales AS
SELECT
    s.transaction_date,
    s.sales_region,
    s.customer_id,
    c.customer_name,
    c.email,
    c.phone,
    c.customer_address,
    s.product_id,
    s.store_id,
    s.quantity,
    s.gross_sales,
    s.net_sales,
    s.total_cost,
    s.profit,
    s.profit_margin_pct,
    -- This label describes group membership. It does not enforce permissions.
    CASE
        WHEN is_account_group_member('pii_authorized')
            THEN 'FULL_PII_ACCESS'
        WHEN is_account_group_member('executives')
          OR is_account_group_member('data_engineers')
            THEN 'EXECUTIVE_FINANCE_ACCESS'
        WHEN is_account_group_member('regional_managers_north')
          OR is_account_group_member('regional_managers_south')
            THEN 'REGIONAL_SCOPED_ACCESS'
        WHEN is_account_group_member('data_analysts')
            THEN 'ANALYST_MASKED_ACCESS'
        ELSE 'UNASSIGNED'
    END AS active_security_context
FROM maven_dev.gold.fact_sales AS s
INNER JOIN maven_dev.gold.dim_customer AS c
    ON s.customer_sk = c.customer_sk;

-- COMMAND ----------

-- Verification | Run after the view exists.
-- Expect 23 classified columns for this scope, with two tags per column.
SELECT table_name, column_name, tag_name, tag_value
FROM maven_dev.information_schema.column_tags
WHERE schema_name = 'gold'
  AND tag_name IN ('sensitivity', 'classification', 'attribute_domain')
ORDER BY table_name, column_name, tag_name;

-- Check visible regions without displaying individual customer records.
SELECT
    current_user() AS logged_in_user,
    sales_region,
    active_security_context,
    COUNT(*) AS total_records
FROM maven_dev.gold.vw_secure_customer_sales
GROUP BY sales_region, active_security_context
ORDER BY sales_region;
