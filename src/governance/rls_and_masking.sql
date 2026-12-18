-- ============================================================================
-- M-67, M-68, M-69, M-149, M-150: Dynamic RLS & Column Masking (Gold Layer)
-- ============================================================================

-- 1. Entitlement Mapping Table (Dynamic changes without data rewrite)
CREATE TABLE IF NOT EXISTS maven_dev.operations.user_region_entitlements (
  principal_name  STRING NOT NULL,
  allowed_region  STRING NOT NULL,
  role_label      STRING,
  updated_at      TIMESTAMP
);
-- Grant SELECT on entitlements table for RLS evaluation
GRANT SELECT ON TABLE maven_dev.operations.user_region_entitlements TO `executives`;
GRANT SELECT ON TABLE maven_dev.operations.user_region_entitlements TO `data_analysts`;
GRANT SELECT ON TABLE maven_dev.operations.user_region_entitlements TO `regional_managers_north`;
GRANT SELECT ON TABLE maven_dev.operations.user_region_entitlements TO `regional_managers_south`;
GRANT SELECT ON TABLE maven_dev.operations.user_region_entitlements TO `pii_authorized`;

TRUNCATE TABLE maven_dev.operations.user_region_entitlements;

INSERT INTO maven_dev.operations.user_region_entitlements VALUES
  ('regional_managers_north',      'NORTH WEST', 'Regional Manager (North)', current_timestamp()),
  ('regional_managers_south',      'SOUTH WEST', 'Regional Manager (South)', current_timestamp()),
  ('prakharmishra.1738@gmail.com', 'ALL',        'Pipeline Owner / Admin',   current_timestamp());

-- 2. Dynamic Row-Level Security UDF (Default-Deny — M-67, M-150)
CREATE OR REPLACE FUNCTION maven_dev.operations.fn_rls_sales_region(region_val STRING)
RETURNS BOOLEAN
RETURN
  CASE
    WHEN is_account_group_member('executives')
      OR is_account_group_member('data_engineers')
      OR is_account_group_member('data_analysts')
      THEN TRUE
    WHEN EXISTS (
      SELECT 1
      FROM maven_dev.operations.user_region_entitlements e
      WHERE (
          is_account_group_member(e.principal_name)
          OR LOWER(e.principal_name) = LOWER(current_user())
        )
        AND (e.allowed_region = 'ALL' OR UPPER(e.allowed_region) = UPPER(region_val))
    )
      THEN TRUE
    ELSE FALSE
  END;

-- 3. Dynamic PII Column Mask UDFs (NULL-safe — M-68, M-149)
CREATE OR REPLACE FUNCTION maven_dev.operations.fn_mask_pii_email(val STRING)
RETURNS STRING
RETURN
  CASE
    WHEN val IS NULL THEN NULL
    WHEN is_account_group_member('pii_authorized') THEN val
    ELSE CONCAT('***@', COALESCE(NULLIF(TRY_ELEMENT_AT(SPLIT(val, '@'), 2), ''), 'redacted.local'))
  END;

CREATE OR REPLACE FUNCTION maven_dev.operations.fn_mask_pii_phone(val STRING)
RETURNS STRING
RETURN
  CASE
    WHEN val IS NULL THEN NULL
    WHEN is_account_group_member('pii_authorized') THEN val
    ELSE CONCAT('XXX-XXX-', RIGHT(val, 4))
  END;

CREATE OR REPLACE FUNCTION maven_dev.operations.fn_mask_pii_name(val STRING)
RETURNS STRING
RETURN
  CASE
    WHEN val IS NULL THEN NULL
    WHEN is_account_group_member('pii_authorized') THEN val
    ELSE CONCAT(LEFT(val, 1), '***')
  END;

CREATE OR REPLACE FUNCTION maven_dev.operations.fn_mask_pii_address(val STRING)
RETURNS STRING
RETURN
  CASE
    WHEN val IS NULL THEN NULL
    WHEN is_account_group_member('pii_authorized') THEN val
    ELSE '*** REDACTED ADDRESS ***'
  END;

-- 4. Sensitive Financial Measure Mask UDF (M-69)
--    data_analysts see NULL for cost/profit/margin; execs, engineers & regional mgrs see actuals
CREATE OR REPLACE FUNCTION maven_dev.operations.fn_mask_financial_double(val DOUBLE)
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

-- 5. Attach Row Filters to Gold Streaming Tables & Materialized Views (M-67, M-150)
ALTER MATERIALIZED VIEW maven_dev.gold.fact_sales
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW maven_dev.gold.fact_returns
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW maven_dev.gold.fact_order_amendments
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW maven_dev.gold.fact_order_amendment_items
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER STREAMING TABLE maven_dev.gold.fact_online_orders
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER STREAMING TABLE maven_dev.gold.fact_online_order_lines
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW maven_dev.gold.gold_customer_analytics
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW maven_dev.gold.gold_revenue_by_region
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW maven_dev.gold.gold_returns_by_month
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW maven_dev.gold.gold_amendments_summary
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW maven_dev.gold.gold_realtime_order_metrics
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

ALTER MATERIALIZED VIEW maven_dev.gold.gold_inventory_status
  SET ROW FILTER maven_dev.operations.fn_rls_sales_region ON (sales_region);

-- 6. Attach PII Column Masks on dim_customer (M-68, M-149)
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN email            SET MASK maven_dev.operations.fn_mask_pii_email;
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN phone            SET MASK maven_dev.operations.fn_mask_pii_phone;
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN customer_name    SET MASK maven_dev.operations.fn_mask_pii_name;
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN first_name       SET MASK maven_dev.operations.fn_mask_pii_name;
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN last_name        SET MASK maven_dev.operations.fn_mask_pii_name;
ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
  ALTER COLUMN customer_address SET MASK maven_dev.operations.fn_mask_pii_address;

-- 7. Attach Financial Measure Masks on facts, dimensions & summaries (M-69)
ALTER MATERIALIZED VIEW maven_dev.gold.dim_product
  ALTER COLUMN product_cost      SET MASK maven_dev.operations.fn_mask_financial_double;

ALTER MATERIALIZED VIEW maven_dev.gold.fact_sales
  ALTER COLUMN unit_cost         SET MASK maven_dev.operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW maven_dev.gold.fact_sales
  ALTER COLUMN total_cost        SET MASK maven_dev.operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW maven_dev.gold.fact_sales
  ALTER COLUMN profit            SET MASK maven_dev.operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW maven_dev.gold.fact_sales
  ALTER COLUMN profit_margin_pct SET MASK maven_dev.operations.fn_mask_financial_double;

ALTER MATERIALIZED VIEW maven_dev.gold.gold_revenue_by_region
  ALTER COLUMN total_cost        SET MASK maven_dev.operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW maven_dev.gold.gold_revenue_by_region
  ALTER COLUMN total_profit      SET MASK maven_dev.operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW maven_dev.gold.gold_revenue_by_region
  ALTER COLUMN profit_margin_pct SET MASK maven_dev.operations.fn_mask_financial_double;

ALTER MATERIALIZED VIEW maven_dev.gold.gold_profit_by_category
  ALTER COLUMN total_cost        SET MASK maven_dev.operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW maven_dev.gold.gold_profit_by_category
  ALTER COLUMN total_profit      SET MASK maven_dev.operations.fn_mask_financial_double;
ALTER MATERIALIZED VIEW maven_dev.gold.gold_profit_by_category
  ALTER COLUMN profit_margin_pct SET MASK maven_dev.operations.fn_mask_financial_double;

-- 8. Verify Attached Policies
SELECT table_schema, table_name, filter_name
FROM maven_dev.information_schema.row_filters
WHERE table_schema = 'gold'
ORDER BY table_name;

SELECT table_schema, table_name, column_name, mask_name
FROM maven_dev.information_schema.column_masks
WHERE table_schema = 'gold'
ORDER BY table_name, column_name;