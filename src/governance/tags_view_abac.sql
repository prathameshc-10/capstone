-- Databricks notebook source
-- ============================================================================
-- 2b. CLASSIFICATION TAGS FOR PAYMENT & REMAINING FINANCIAL ATTRIBUTES (M-73)
-- ============================================================================
ALTER MATERIALIZED VIEW maven_dev.gold.fact_online_orders
  ALTER COLUMN payment_method     SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');
ALTER MATERIALIZED VIEW maven_dev.gold.fact_online_orders
  ALTER COLUMN payment_currency   SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');
ALTER MATERIALIZED VIEW maven_dev.gold.fact_online_orders
  ALTER COLUMN order_gross_amount SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');

ALTER MATERIALIZED VIEW maven_dev.gold.gold_realtime_order_metrics
  ALTER COLUMN payment_method     SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');
ALTER MATERIALIZED VIEW maven_dev.gold.gold_realtime_order_metrics
  ALTER COLUMN payment_currency   SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');

ALTER MATERIALIZED VIEW maven_dev.gold.fact_order_amendments
  ALTER COLUMN currency           SET TAGS ('sensitivity' = 'financial', 'attribute_domain' = 'payment');

ALTER MATERIALIZED VIEW maven_dev.gold.dim_product
  ALTER COLUMN product_cost       SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');

ALTER MATERIALIZED VIEW maven_dev.gold.gold_profit_by_category
  ALTER COLUMN total_cost         SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.gold_profit_by_category
  ALTER COLUMN total_profit       SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');
ALTER MATERIALIZED VIEW maven_dev.gold.gold_profit_by_category
  ALTER COLUMN profit_margin_pct  SET TAGS ('sensitivity' = 'financial', 'classification' = 'confidential');

-- ============================================================================
-- 3. DYNAMIC SECURE CONSUMPTION VIEW (A-75)
--    Combines fact_sales + current dim_customer with live role-based context and
--    inherits underlying RLS, column masks & ABAC for governed BI consumption.
-- ============================================================================
CREATE OR REPLACE VIEW maven_dev.gold.vw_secure_customer_sales
COMMENT 'A-75 Dynamic Secure View enforcing persona-based RLS, PII masking, and financial redaction'
AS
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
  s.discount_amount,
  s.net_sales,
  s.total_cost,
  s.profit,
  s.profit_margin_pct,
  CASE
    WHEN is_account_group_member('pii_authorized') THEN 'FULL_PII_ACCESS'
    WHEN is_account_group_member('executives')
      OR is_account_group_member('data_engineers') THEN 'EXECUTIVE_FINANCE_ACCESS'
    WHEN is_account_group_member('regional_managers_north')
      OR is_account_group_member('regional_managers_south') THEN 'REGIONAL_SCOPED_ACCESS'
    ELSE 'ANALYST_MASKED_ACCESS'
  END AS active_security_context
FROM maven_dev.gold.fact_sales s
INNER JOIN maven_dev.gold.dim_customer c
  ON s.customer_id = c.customer_id
  AND c.is_current = TRUE;

GRANT SELECT ON VIEW maven_dev.gold.vw_secure_customer_sales TO `data_engineers`;
GRANT SELECT ON VIEW maven_dev.gold.vw_secure_customer_sales TO `executives`;
GRANT SELECT ON VIEW maven_dev.gold.vw_secure_customer_sales TO `data_analysts`;
GRANT SELECT ON VIEW maven_dev.gold.vw_secure_customer_sales TO `regional_managers_north`;
GRANT SELECT ON VIEW maven_dev.gold.vw_secure_customer_sales TO `regional_managers_south`;
GRANT SELECT ON VIEW maven_dev.gold.vw_secure_customer_sales TO `pii_authorized`;

-- ============================================================================
-- 4. VERIFY TAGS, ABAC POLICY & SECURE VIEW (Screenshot for Evidence)
-- ============================================================================
SELECT table_name, column_name, tag_name, tag_value
FROM maven_dev.information_schema.column_tags
WHERE schema_name = 'gold'
ORDER BY table_name, column_name, tag_name;

SHOW POLICIES ON SCHEMA maven_dev.gold;

SELECT customer_id, customer_name, email, phone, customer_address, sales_region, net_sales, profit, active_security_context
FROM maven_dev.gold.vw_secure_customer_sales
LIMIT 5;