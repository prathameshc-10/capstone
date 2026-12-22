-- ==============================================================================
-- DELTA SHARING (OPENSHARING) SETUP — B-116
-- Exposes curated, non-PII Gold Materialized Views to external partners (read-only).
-- NOTE: dim_customer is intentionally excluded so PII never leaves the workspace.
-- ==============================================================================

-- 1. Create the Share
CREATE SHARE IF NOT EXISTS maven_market_gold_share
COMMENT 'Read-only curated Gold retail datasets shared via OpenSharing (non-PII, B-116)';

-- 2. Add curated non-PII Gold Materialized Views
ALTER SHARE maven_market_gold_share
ADD MATERIALIZED VIEW maven_prod.gold.dim_product
AS retail_analytics.dim_product;

ALTER SHARE maven_market_gold_share
ADD MATERIALIZED VIEW maven_prod.gold.dim_store
AS retail_analytics.dim_store;

ALTER SHARE maven_market_gold_share
ADD MATERIALIZED VIEW maven_prod.gold.dim_region
AS retail_analytics.dim_region;

ALTER SHARE maven_market_gold_share
ADD MATERIALIZED VIEW maven_prod.gold.gold_revenue_by_region
AS retail_analytics.gold_revenue_by_region;

ALTER SHARE maven_market_gold_share
ADD MATERIALIZED VIEW maven_prod.gold.gold_profit_by_category
AS retail_analytics.gold_profit_by_category;

-- 3. Create an Open-Protocol (Bearer-Token) Recipient
CREATE RECIPIENT IF NOT EXISTS external_bi_partner
COMMENT 'External analytics partner consuming Maven Market Gold datasets via OpenSharing';

-- 4. Grant read-only SELECT access on the Share to the Recipient
GRANT SELECT ON SHARE maven_market_gold_share
TO RECIPIENT external_bi_partner;

-- 5. Verify Share contents & retrieve the one-time Recipient activation link
SHOW ALL IN SHARE maven_market_gold_share;
DESCRIBE RECIPIENT external_bi_partner;

-- ==============================================================================
-- OPTIONAL: Instant Access Revocation (for governance/viva demonstration)
-- ==============================================================================
-- REVOKE SELECT ON SHARE maven_market_gold_share FROM RECIPIENT external_bi_partner;