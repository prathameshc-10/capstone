-- ============================================================================
-- MAVEN MARKET ENTERPRISE CAPSTONE
-- Governance, Security and Privacy
-- Unity Catalog Role-Based Access Control (RBAC)
-- Requirements: M-65, M-66, M-144, M-148
-- Environment: DEV
-- ============================================================================


-- ============================================================================
-- 1. CATALOG-LEVEL ACCESS
-- Allow authorized groups to access the development catalog
-- ============================================================================

GRANT USE CATALOG ON CATALOG maven_dev TO `data_engineers`;
GRANT USE CATALOG ON CATALOG maven_dev TO `data_analysts`;
GRANT USE CATALOG ON CATALOG maven_dev TO `executives`;
GRANT USE CATALOG ON CATALOG maven_dev TO `regional_managers_north`;
GRANT USE CATALOG ON CATALOG maven_dev TO `regional_managers_south`;


-- ============================================================================
-- 2. REMOVE EXCESSIVE SCHEMA-LEVEL PERMISSIONS
-- Implement the principle of least privilege
-- ============================================================================

REVOKE SELECT ON SCHEMA maven_dev.semantic FROM `data_analysts`;
REVOKE SELECT ON SCHEMA maven_dev.semantic FROM `executives`;
REVOKE SELECT ON SCHEMA maven_dev.semantic FROM `regional_managers_north`;
REVOKE SELECT ON SCHEMA maven_dev.semantic FROM `regional_managers_south`;
REVOKE SELECT ON SCHEMA maven_dev.semantic FROM `pii_authorized`;


-- ============================================================================
-- 3. DATA ENGINEERS
-- Access to selected Gold objects and all Semantic views
-- ============================================================================

GRANT USE SCHEMA ON SCHEMA maven_dev.gold
TO `data_engineers`;

GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.semantic
TO `data_engineers`;

-- Gold Objects

GRANT SELECT ON maven_dev.gold.fact_sales
TO `data_engineers`;

GRANT SELECT ON maven_dev.gold.fact_returns
TO `data_engineers`;

GRANT SELECT ON maven_dev.gold.dim_customer
TO `data_engineers`;

GRANT SELECT ON maven_dev.gold.dim_product
TO `data_engineers`;

GRANT SELECT ON maven_dev.gold.dim_store
TO `data_engineers`;

-- M-106 Operational Monitoring

GRANT USE SCHEMA ON SCHEMA maven_dev.operations
TO `data_engineers`;

GRANT SELECT ON TABLE maven_dev.operations.ops_cost_usage
TO `data_engineers`;

GRANT SELECT ON TABLE maven_dev.operations.ops_job_runs
TO `data_engineers`;

GRANT SELECT ON TABLE maven_dev.operations.ops_job_task_runs
TO `data_engineers`;

GRANT SELECT ON TABLE maven_dev.operations.ops_pipeline_runs
TO `data_engineers`;

GRANT SELECT ON TABLE maven_dev.operations.ops_data_freshness
TO `data_engineers`;

GRANT SELECT ON TABLE maven_dev.operations.ops_dq_rule_results
TO `data_engineers`;

GRANT SELECT ON TABLE maven_dev.operations.ldp_batch_event_log
TO `data_engineers`;

GRANT SELECT ON TABLE maven_dev.operations.ldp_streaming_event_log
TO `data_engineers`;


-- ============================================================================
-- 4. DATA ANALYSTS
-- Read-only access to approved Gold objects and Semantic views
-- PII and financial masking enforced through column masks
-- ============================================================================

GRANT USE SCHEMA ON SCHEMA maven_dev.gold
TO `data_analysts`;

GRANT USE SCHEMA ON SCHEMA maven_dev.semantic
TO `data_analysts`;

-- Gold Objects

GRANT SELECT ON maven_dev.gold.fact_sales
TO `data_analysts`;

GRANT SELECT ON maven_dev.gold.fact_returns
TO `data_analysts`;

GRANT SELECT ON maven_dev.gold.dim_customer
TO `data_analysts`;

GRANT SELECT ON maven_dev.gold.dim_product
TO `data_analysts`;

GRANT SELECT ON maven_dev.gold.dim_store
TO `data_analysts`;

-- Semantic Views

GRANT SELECT ON VIEW maven_dev.semantic.sales_transactions
TO `data_analysts`;

GRANT SELECT ON VIEW maven_dev.semantic.regional_revenue_summary
TO `data_analysts`;

GRANT SELECT ON VIEW maven_dev.semantic.returns_detail
TO `data_analysts`;

GRANT SELECT ON VIEW maven_dev.semantic.monthly_returns_summary
TO `data_analysts`;

GRANT SELECT ON VIEW maven_dev.semantic.store_inventory_health
TO `data_analysts`;

GRANT SELECT ON VIEW maven_dev.semantic.customer_lifetime_value
TO `data_analysts`;

GRANT SELECT ON VIEW maven_dev.semantic.category_profit_summary
TO `data_analysts`;

GRANT SELECT ON VIEW maven_dev.semantic.customer_profiles
TO `data_analysts`;


-- ============================================================================
-- 5. EXECUTIVES
-- Access to business performance and financial reporting
-- ============================================================================

GRANT USE SCHEMA ON SCHEMA maven_dev.gold
TO `executives`;

GRANT USE SCHEMA ON SCHEMA maven_dev.semantic
TO `executives`;

-- Gold Objects

GRANT SELECT ON maven_dev.gold.fact_sales
TO `executives`;

GRANT SELECT ON maven_dev.gold.fact_returns
TO `executives`;

GRANT SELECT ON maven_dev.gold.dim_product
TO `executives`;

GRANT SELECT ON maven_dev.gold.dim_store
TO `executives`;

-- Semantic Views

GRANT SELECT ON VIEW maven_dev.semantic.sales_transactions
TO `executives`;

GRANT SELECT ON VIEW maven_dev.semantic.regional_revenue_summary
TO `executives`;

GRANT SELECT ON VIEW maven_dev.semantic.returns_detail
TO `executives`;

GRANT SELECT ON VIEW maven_dev.semantic.monthly_returns_summary
TO `executives`;

GRANT SELECT ON VIEW maven_dev.semantic.store_inventory_health
TO `executives`;

GRANT SELECT ON VIEW maven_dev.semantic.customer_lifetime_value
TO `executives`;

GRANT SELECT ON VIEW maven_dev.semantic.category_profit_summary
TO `executives`;


-- ============================================================================
-- 6. REGIONAL MANAGERS - NORTH
-- Regional restrictions enforced through dynamic Row-Level Security
-- ============================================================================

GRANT USE SCHEMA ON SCHEMA maven_dev.gold
TO `regional_managers_north`;

GRANT USE SCHEMA ON SCHEMA maven_dev.semantic
TO `regional_managers_north`;

-- Gold Objects

GRANT SELECT ON maven_dev.gold.fact_sales
TO `regional_managers_north`;

-- Semantic Views

GRANT SELECT ON VIEW maven_dev.semantic.sales_transactions
TO `regional_managers_north`;

GRANT SELECT ON VIEW maven_dev.semantic.regional_revenue_summary
TO `regional_managers_north`;

GRANT SELECT ON VIEW maven_dev.semantic.returns_detail
TO `regional_managers_north`;

GRANT SELECT ON VIEW maven_dev.semantic.monthly_returns_summary
TO `regional_managers_north`;

GRANT SELECT ON VIEW maven_dev.semantic.store_inventory_health
TO `regional_managers_north`;


-- ============================================================================
-- 7. REGIONAL MANAGERS - SOUTH
-- Regional restrictions enforced through dynamic Row-Level Security
-- ============================================================================

GRANT USE SCHEMA ON SCHEMA maven_dev.gold
TO `regional_managers_south`;

GRANT USE SCHEMA ON SCHEMA maven_dev.semantic
TO `regional_managers_south`;

-- Gold Objects

GRANT SELECT ON maven_dev.gold.fact_sales
TO `regional_managers_south`;

-- Semantic Views

GRANT SELECT ON VIEW maven_dev.semantic.sales_transactions
TO `regional_managers_south`;

GRANT SELECT ON VIEW maven_dev.semantic.regional_revenue_summary
TO `regional_managers_south`;

GRANT SELECT ON VIEW maven_dev.semantic.returns_detail
TO `regional_managers_south`;

GRANT SELECT ON VIEW maven_dev.semantic.monthly_returns_summary
TO `regional_managers_south`;

GRANT SELECT ON VIEW maven_dev.semantic.store_inventory_health
TO `regional_managers_south`;


-- ============================================================================
-- 8. PII AUTHORIZATION
-- ============================================================================

-- The pii_authorized group controls visibility of sensitive customer data.
-- Dynamic column masking is implemented in rls_and_masking.sql.
-- Users require an underlying business role to access the dataset.
-- No additional SELECT privileges are granted through this group.


-- ============================================================================
-- 9. BRONZE AND SILVER ACCESS RESTRICTIONS
-- ============================================================================

-- Business users receive no Bronze or Silver access through this script.
-- Administrative and pipeline permissions are managed separately.
-- Row filters and column masks are maintained in rls_and_masking.sql.


-- ============================================================================
-- 10. PERMISSION VERIFICATION
-- ============================================================================

SHOW GRANTS ON CATALOG maven_dev;

SHOW GRANTS ON SCHEMA maven_dev.bronze;

SHOW GRANTS ON SCHEMA maven_dev.silver;

SHOW GRANTS ON SCHEMA maven_dev.gold;

SHOW GRANTS ON SCHEMA maven_dev.semantic;

SHOW GRANTS ON TABLE maven_dev.gold.fact_sales;

SHOW GRANTS ON TABLE maven_dev.gold.dim_customer;

SHOW GRANTS ON VIEW maven_dev.semantic.sales_transactions;