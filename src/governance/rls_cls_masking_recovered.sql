-- Databricks notebook source

CREATE WIDGET DROPDOWN target_catalog DEFAULT 'maven_dev'
CHOICES SELECT * FROM VALUES ('maven_dev'), ('maven_test'), ('maven_prod') AS choices(catalog_name);

-- COMMAND ----------

-- Preview only. Rerun after changing the dropdown. The next three cells change policies.
-- Run All also restores the two North/South mappings in the selected catalog.
SELECT assert_true(:target_catalog IN ('maven_dev', 'maven_test', 'maven_prod'), 'Invalid catalog');
USE CATALOG IDENTIFIER(:target_catalog);
SELECT current_catalog() AS selected_catalog, current_user() AS running_as;

-- COMMAND ----------

-- Apply mappings and functions to the selected catalog.
SELECT assert_true(:target_catalog IN ('maven_dev', 'maven_test', 'maven_prod'), 'Invalid catalog');
USE CATALOG IDENTIFIER(:target_catalog);

-- ============================================================================
-- Dynamic RLS & Column Masking (Gold Layer)
-- ============================================================================

-- 1. Entitlement Mapping Table (Dynamic changes without data rewrite)
CREATE TABLE IF NOT EXISTS operations.user_region_entitlements (
  principal_name  STRING NOT NULL,
  allowed_region  STRING NOT NULL,
  role_label      STRING,
  updated_at      TIMESTAMP
);
-- Update only the two regional groups. Preserve unrelated entitlements.
MERGE INTO operations.user_region_entitlements AS target
USING (VALUES
  ('regional_managers_north', 'NORTH WEST', 'Regional Manager (North)'),
  ('regional_managers_south', 'SOUTH WEST', 'Regional Manager (South)')
) AS src(principal_name, allowed_region, role_label)
ON target.principal_name = src.principal_name
WHEN MATCHED THEN UPDATE SET
  allowed_region = src.allowed_region, role_label = src.role_label, updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (principal_name, allowed_region, role_label, updated_at)
VALUES (src.principal_name, src.allowed_region, src.role_label, current_timestamp());

-- 2. Dynamic Row-Level Security UDF (Default-Deny — M-67, M-150)
CREATE OR REPLACE FUNCTION operations.fn_rls_sales_region(region_val STRING)
RETURNS BOOLEAN
RETURN
  CASE
    WHEN is_account_group_member('executives')
      OR is_account_group_member('data_engineers')
      OR is_account_group_member('data_analysts')
      THEN TRUE
    WHEN EXISTS (
      SELECT 1
      FROM operations.user_region_entitlements e
      WHERE is_account_group_member(e.principal_name)
          AND e.allowed_region = region_val
    )
      THEN TRUE
    ELSE FALSE
  END;

-- 3. Dynamic PII Column Mask UDFs 
CREATE OR REPLACE FUNCTION operations.fn_mask_pii_email(val STRING)
RETURNS STRING
RETURN
  CASE
    WHEN val IS NULL THEN NULL
    WHEN is_account_group_member('pii_authorized') THEN val
    ELSE CONCAT('***@', COALESCE(NULLIF(TRY_ELEMENT_AT(SPLIT(val, '@'), 2), ''), 'redacted.local'))
  END;

CREATE OR REPLACE FUNCTION operations.fn_mask_pii_phone(val STRING)
RETURNS STRING
RETURN
  CASE
    WHEN val IS NULL THEN NULL
    WHEN is_account_group_member('pii_authorized') THEN val
    ELSE CONCAT('XXX-XXX-', RIGHT(val, 4))
  END;

CREATE OR REPLACE FUNCTION operations.fn_mask_pii_name(val STRING)
RETURNS STRING
RETURN
  CASE
    WHEN val IS NULL THEN NULL
    WHEN is_account_group_member('pii_authorized') THEN val
    ELSE CONCAT(LEFT(val, 1), '***')
  END;

CREATE OR REPLACE FUNCTION operations.fn_mask_pii_address(val STRING)
RETURNS STRING
RETURN
  CASE
    WHEN val IS NULL THEN NULL
    WHEN is_account_group_member('pii_authorized') THEN val
    ELSE '*** REDACTED ADDRESS ***'
  END;

-- COMMAND ----------

-- 4. Financial masking. The existing personal exception applies only in DEV.
BEGIN
  IF :target_catalog NOT IN ('maven_dev', 'maven_test', 'maven_prod') OR current_catalog() <> :target_catalog THEN
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Confirm the catalog and run the preceding cell first.';
  END IF;
  IF current_catalog() = 'maven_dev' THEN
    CREATE OR REPLACE FUNCTION operations.fn_mask_financial_double(val DOUBLE)
    RETURNS DOUBLE
    RETURN
      CASE
        WHEN val IS NULL THEN NULL
        WHEN is_account_group_member('executives')
          OR is_account_group_member('data_engineers')
          OR is_account_group_member('regional_managers_north')
          OR is_account_group_member('regional_managers_south')
          OR LOWER(current_user()) = 'prakharmishra.1738@gmail.com'
          THEN val
        ELSE NULL
      END;
  ELSE
    CREATE OR REPLACE FUNCTION operations.fn_mask_financial_double(val DOUBLE)
    RETURNS DOUBLE
    RETURN
      CASE
        WHEN val IS NULL THEN NULL
        WHEN is_account_group_member('executives')
          OR is_account_group_member('data_engineers')
          OR is_account_group_member('regional_managers_north')
          OR is_account_group_member('regional_managers_south')
          THEN val
        ELSE NULL
      END;
  END IF;
END;

-- COMMAND ----------

SELECT assert_true(:target_catalog IN ('maven_dev', 'maven_test', 'maven_prod'), 'Invalid catalog');
USE CATALOG IDENTIFIER(:target_catalog);

-- 5. Attach Row Filters to Gold Streaming Tables & Materialized Views
ALTER MATERIALIZED VIEW gold.fact_sales
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW gold.fact_returns
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW gold.fact_order_amendments
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW gold.fact_order_amendment_items
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER STREAMING TABLE gold.fact_online_orders
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER STREAMING TABLE gold.fact_online_order_lines
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW gold.gold_customer_analytics
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW gold.gold_revenue_by_region
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW gold.gold_returns_by_month
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW gold.gold_amendments_summary
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW gold.gold_realtime_order_metrics
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW gold.gold_inventory_status
  SET ROW FILTER operations.fn_rls_sales_region ON (sales_region);

-- 6. Attach PII Column Masks on dim_customer (M-68, M-149)
ALTER MATERIALIZED VIEW gold.dim_customer
  ALTER COLUMN email            SET MASK operations.fn_mask_pii_email;
ALTER MATERIALIZED VIEW gold.dim_customer
  ALTER COLUMN phone            SET MASK operations.fn_mask_pii_phone;
ALTER MATERIALIZED VIEW gold.dim_customer
  ALTER COLUMN customer_name    SET MASK operations.fn_mask_pii_name;
ALTER MATERIALIZED VIEW gold.dim_customer
  ALTER COLUMN first_name       SET MASK operations.fn_mask_pii_name;
ALTER MATERIALIZED VIEW gold.dim_customer
  ALTER COLUMN last_name        SET MASK operations.fn_mask_pii_name;
ALTER MATERIALIZED VIEW gold.dim_customer
  ALTER COLUMN customer_address SET MASK operations.fn_mask_pii_address;

-- 7. Attach Financial Measure Masks on facts, dimensions & summaries (M-69)
ALTER MATERIALIZED VIEW gold.dim_product
  ALTER COLUMN product_cost      SET MASK operations.fn_mask_financial_double;

ALTER MATERIALIZED VIEW gold.fact_sales
  ALTER COLUMN unit_cost         SET MASK operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW gold.fact_sales
  ALTER COLUMN total_cost        SET MASK operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW gold.fact_sales
  ALTER COLUMN profit            SET MASK operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW gold.fact_sales
  ALTER COLUMN profit_margin_pct SET MASK operations.fn_mask_financial_double;

ALTER MATERIALIZED VIEW gold.gold_revenue_by_region
  ALTER COLUMN total_cost        SET MASK operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW gold.gold_revenue_by_region
  ALTER COLUMN total_profit      SET MASK operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW gold.gold_revenue_by_region
  ALTER COLUMN profit_margin_pct SET MASK operations.fn_mask_financial_double;

ALTER MATERIALIZED VIEW gold.gold_profit_by_category
  ALTER COLUMN total_cost        SET MASK operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW gold.gold_profit_by_category
  ALTER COLUMN total_profit      SET MASK operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW gold.gold_profit_by_category
  ALTER COLUMN profit_margin_pct SET MASK operations.fn_mask_financial_double;

-- COMMAND ----------

SELECT assert_true(:target_catalog IN ('maven_dev', 'maven_test', 'maven_prod'), 'Invalid catalog');
USE CATALOG IDENTIFIER(:target_catalog);

-- 8. Verify Attached Policies
SELECT table_schema, table_name, filter_name
FROM information_schema.row_filters
WHERE table_schema = 'gold'
ORDER BY table_name;

SELECT table_schema, table_name, column_name, mask_name
FROM information_schema.column_masks
WHERE table_schema = 'gold'
ORDER BY table_name, column_name;

