# Databricks notebook source
# Databricks notebook source
# Cell 1: Parameters & Semantic Schema Creation (A-58)

dbutils.widgets.text("env", "dev", "Environment (dev/test/prod)")
dbutils.widgets.text("catalog", "", "Catalog Override (blank = maven_<env>)")
dbutils.widgets.text("gold_schema", "gold", "Source Gold Schema")
dbutils.widgets.text("semantic_schema", "semantic", "Target Semantic Schema")

ENV = dbutils.widgets.get("env").strip().lower() or "dev"
CATALOG = dbutils.widgets.get("catalog").strip() or f"maven_{ENV}"
GOLD = f"{CATALOG}.{dbutils.widgets.get('gold_schema').strip() or 'gold'}"
SEMANTIC = f"{CATALOG}.{dbutils.widgets.get('semantic_schema').strip() or 'semantic'}"

print(f"Building A-58 Semantic Layer: {GOLD} -> {SEMANTIC}")

spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS {SEMANTIC}
COMMENT 'A-58 Business-Friendly Semantic Layer: Plain-English Unity Catalog views over Gold star schema and real-time streams, hiding technical keys and source-system jargon.'
""")

# COMMAND ----------

# COMMAND ----------
# Cell 2: Sales & Profitability Views (sales_transactions, regional_revenue_summary, category_profit_summary)

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.sales_transactions
COMMENT 'Business-friendly POS sales transactions pre-joined with Calendar, Store, Product, and point-in-time Customer attributes. Hides technical surrogate keys while inheriting Unity Catalog RLS and PII/financial column masks.'
AS
SELECT
  f.transaction_date                                    AS transaction_date,
  c.year                                                AS calendar_year,
  c.quarter                                             AS calendar_quarter,
  c.month                                               AS calendar_month,
  c.month_name                                          AS month_name,
  c.day_of_week                                         AS day_of_week,
  c.is_weekend                                          AS is_weekend,
  f.sales_region                                        AS sales_region,
  s.sales_district                                      AS sales_district,
  s.store_name                                          AS store_name,
  s.store_type                                          AS store_type,
  s.store_city                                          AS store_city,
  s.store_state                                         AS store_state,
  s.store_country                                       AS store_country,
  p.product_family                                      AS product_family,
  p.product_department                                  AS product_department,
  p.product_category                                    AS product_category,
  p.product_subcategory                                 AS product_subcategory,
  p.product_brand                                       AS brand_name,
  p.product_name                                        AS product_name,
  p.product_sku                                         AS product_sku,
  p.is_perishable                                       AS is_perishable,
  (p.recyclable = 1)                                    AS is_recyclable,
  (p.low_fat = 1)                                       AS is_low_fat,
  f.customer_id                                         AS customer_id,
  cust.customer_name                                    AS customer_name,
  cust.member_card                                      AS loyalty_card_tier,
  cust.customer_city                                    AS customer_city,
  cust.customer_state_province                          AS customer_state,
  cust.customer_country                                 AS customer_country,
  f.quantity                                            AS units_sold,
  f.unit_retail_price                                   AS unit_retail_price,
  f.unit_cost                                           AS unit_cost,
  f.gross_sales                                         AS gross_revenue,
  f.discount_amount                                     AS discount_amount,
  f.net_sales                                           AS net_revenue,
  f.total_cost                                          AS product_cost,
  f.profit                                              AS gross_profit,
  f.profit_margin_pct                                   AS profit_margin_pct,
  f.stock_date                                          AS stock_date,
  f.days_in_stock                                       AS days_in_stock
FROM {GOLD}.fact_sales f
LEFT JOIN {GOLD}.dim_calendar c  ON f.date_key    = c.date_key
LEFT JOIN {GOLD}.dim_product  p  ON f.product_id  = p.product_id
LEFT JOIN {GOLD}.dim_store    s  ON f.store_id    = s.store_id
LEFT JOIN {GOLD}.dim_customer cust ON f.customer_sk = cust.customer_sk
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.regional_revenue_summary
COMMENT 'Monthly revenue, volume, cost, and profit summary by sales region for executive and regional manager dashboards.'
AS
SELECT
  sales_region                                          AS sales_region,
  year                                                  AS calendar_year,
  month                                                 AS calendar_month,
  month_name                                            AS month_name,
  transaction_count                                     AS transaction_count,
  total_units_sold                                      AS units_sold,
  total_gross_sales                                     AS gross_revenue,
  total_net_sales                                       AS net_revenue,
  total_cost                                            AS product_cost,
  total_profit                                          AS gross_profit,
  profit_margin_pct                                     AS profit_margin_pct
FROM {GOLD}.gold_revenue_by_region
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.category_profit_summary
COMMENT 'Monthly profitability breakdown by product family, category, and brand.'
AS
SELECT
  year                                                  AS calendar_year,
  month                                                 AS calendar_month,
  product_family                                        AS product_family,
  product_category                                      AS product_category,
  product_brand                                         AS brand_name,
  units_sold                                            AS units_sold,
  gross_sales                                           AS gross_revenue,
  net_sales                                             AS net_revenue,
  total_cost                                            AS product_cost,
  total_profit                                          AS gross_profit,
  profit_margin_pct                                     AS profit_margin_pct
FROM {GOLD}.gold_profit_by_category
""")

# COMMAND ----------

# COMMAND ----------
# Cell 3: Returns & Order Amendments Views

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.returns_detail
COMMENT 'Business-friendly product returns view enriched with Calendar, Store, and Product attributes.'
AS
SELECT
  r.return_date                                         AS return_date,
  c.year                                                AS calendar_year,
  c.quarter                                             AS calendar_quarter,
  c.month                                               AS calendar_month,
  c.month_name                                          AS month_name,
  r.sales_region                                        AS sales_region,
  s.sales_district                                      AS sales_district,
  s.store_name                                          AS store_name,
  s.store_type                                          AS store_type,
  s.store_city                                          AS store_city,
  s.store_state                                         AS store_state,
  p.product_family                                      AS product_family,
  p.product_department                                  AS product_department,
  p.product_category                                    AS product_category,
  p.product_subcategory                                 AS product_subcategory,
  p.product_brand                                       AS brand_name,
  p.product_name                                        AS product_name,
  r.return_quantity                                     AS units_returned,
  r.return_value                                        AS returned_amount
FROM {GOLD}.fact_returns r
LEFT JOIN {GOLD}.dim_calendar c ON r.date_key   = c.date_key
LEFT JOIN {GOLD}.dim_product  p ON r.product_id = p.product_id
LEFT JOIN {GOLD}.dim_store    s ON r.store_id   = s.store_id
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.monthly_returns_summary
COMMENT 'Monthly return rate percentage, returned units, and returned dollar value by sales region.'
AS
SELECT
  year                                                  AS calendar_year,
  month                                                 AS calendar_month,
  sales_region                                          AS sales_region,
  units_sold                                            AS units_sold,
  net_sales                                             AS net_revenue,
  units_returned                                        AS units_returned,
  return_value                                          AS returned_amount,
  return_rate_pct                                       AS return_rate_pct
FROM {GOLD}.gold_returns_by_month
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.order_amendments_detail
COMMENT 'Order amendment headers enriched with store, promotion, and point-in-time customer context.'
AS
SELECT
  a.amendment_id                                        AS amendment_id,
  a.order_id                                            AS order_id,
  a.amendment_date                                      AS amendment_date,
  a.event_timestamp                                     AS amended_at,
  c.year                                                AS calendar_year,
  c.month                                               AS calendar_month,
  c.month_name                                          AS month_name,
  a.sales_region                                        AS sales_region,
  s.store_name                                          AS store_name,
  a.customer_id                                         AS customer_id,
  cust.customer_name                                    AS customer_name,
  a.amendment_type                                      AS amendment_type,
  a.status                                              AS amendment_status,
  a.currency                                            AS currency_code,
  a.amended_item_count                                  AS amended_item_count,
  a.total_adjustment_amount                             AS adjustment_amount,
  a.requested_by                                        AS requested_by,
  COALESCE(a.promo_code, pr.promotion_code)             AS promotion_code,
  pr.promo_name                                         AS promotion_name
FROM {GOLD}.fact_order_amendments a
LEFT JOIN {GOLD}.dim_calendar  c    ON a.date_key     = c.date_key
LEFT JOIN {GOLD}.dim_store     s    ON a.store_id     = s.store_id
LEFT JOIN {GOLD}.dim_promotion pr   ON a.promotion_id = pr.promotion_id
LEFT JOIN {GOLD}.dim_customer  cust ON a.customer_sk  = cust.customer_sk
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.order_amendments_summary
COMMENT 'Monthly order amendment volume and approved vs total adjustment amounts by region, type, status, and currency.'
AS
SELECT
  year                                                  AS calendar_year,
  month                                                 AS calendar_month,
  sales_region                                          AS sales_region,
  amendment_type                                        AS amendment_type,
  status                                                AS amendment_status,
  currency                                              AS currency_code,
  amendment_count                                       AS amendment_count,
  total_amended_items                                   AS total_amended_items,
  total_adjustment_amount                               AS total_adjustment_amount,
  approved_adjustment_amount                            AS approved_adjustment_amount
FROM {GOLD}.gold_amendments_summary
""")

# COMMAND ----------

# COMMAND ----------
# Cell 4: Current Customer Profiles, Customer LTV & Promotions Views

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.customer_profiles
COMMENT 'Current active customer directory (filtered to latest SCD Type 2 version so business queries never duplicate customers). Inherits Unity Catalog PII column masks.'
AS
SELECT
  customer_id                                           AS customer_id,
  customer_name                                         AS customer_name,
  email                                                 AS email_address,
  phone                                                 AS phone_number,
  customer_address                                      AS street_address,
  customer_city                                         AS city,
  customer_state_province                               AS state_province,
  customer_country                                      AS country,
  customer_postal_code                                  AS postal_code,
  region                                                AS customer_region,
  member_card                                           AS loyalty_card_tier,
  acct_open_date                                        AS account_opened_date,
  gender                                                AS gender,
  marital_status                                        AS marital_status,
  education                                             AS education_level,
  occupation                                            AS occupation,
  yearly_income                                         AS income_bracket,
  homeowner                                             AS homeowner_status,
  total_children                                        AS total_children,
  num_children_at_home                                  AS children_at_home
FROM {GOLD}.dim_customer
WHERE is_current = TRUE
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.customer_lifetime_value
COMMENT 'Customer retention, loyalty tier, spend segment, and cohort analytics enriched with current customer profile attributes.'
AS
SELECT
  ca.customer_id                                        AS customer_id,
  cust.customer_name                                    AS customer_name,
  cust.member_card                                      AS loyalty_card_tier,
  cust.customer_city                                    AS city,
  cust.customer_state_province                          AS state_province,
  ca.sales_region                                       AS sales_region,
  ca.total_transactions                                 AS total_transactions,
  ca.total_units_purchased                              AS total_units_purchased,
  ca.lifetime_value                                     AS lifetime_value,
  ca.avg_basket_value                                   AS average_basket_value,
  ca.first_purchase_date                                AS first_purchase_date,
  ca.last_purchase_date                                 AS last_purchase_date,
  TO_DATE(ca.cohort_month)                              AS cohort_month,
  ca.customer_tenure_days                               AS customer_tenure_days,
  (ca.is_repeat_customer = 1)                           AS is_repeat_customer,
  ca.repeat_status                                      AS repeat_status,
  ca.loyalty_score                                      AS loyalty_score,
  ca.loyalty_tier                                       AS loyalty_tier,
  ca.customer_segment                                   AS customer_segment,
  ca.ltv_spend_bucket                                   AS spend_tier,
  ca.units_purchased_bucket                             AS volume_tier
FROM {GOLD}.gold_customer_analytics ca
LEFT JOIN {GOLD}.dim_customer cust
  ON ca.customer_id = cust.customer_id AND cust.is_current = TRUE
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.promotions_catalog
COMMENT 'Marketing promotions directory with active status, discount percentages, and regional applicability.'
AS
SELECT
  promotion_code                                        AS promotion_code,
  promo_name                                            AS promotion_name,
  promo_type                                            AS promotion_type,
  discount_pct                                          AS discount_pct,
  min_order_amount                                      AS minimum_order_amount,
  applicable_region                                     AS applicable_region,
  start_date                                            AS start_date,
  end_date                                              AS end_date,
  is_active                                             AS is_active
FROM {GOLD}.dim_promotion
""")

# COMMAND ----------

# COMMAND ----------
# Cell 5: Real-Time Online Orders & Store Inventory Views

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.online_orders_live
COMMENT 'Near-real-time online order headers enriched with store details. Keeps promotion codes as an array to prevent revenue duplication.'
AS
SELECT
  o.order_id                                            AS order_id,
  o.order_date                                          AS order_date,
  o.event_time                                          AS ordered_at,
  o.sales_region                                        AS sales_region,
  s.store_name                                          AS store_name,
  o.customer_id                                         AS customer_id,
  o.shipping_city                                       AS shipping_city,
  o.shipping_country                                    AS shipping_country,
  o.shipping_method                                     AS shipping_method,
  o.payment_method                                      AS payment_method,
  o.payment_currency                                    AS currency_code,
  o.order_status                                        AS order_status,
  o.promotion_codes                                     AS promotion_codes,
  o.promo_code_count                                    AS promotion_count,
  o.order_total_qty                                     AS units_ordered,
  o.order_gross_amount                                  AS order_gross_revenue,
  o.ingestion_latency_sec                               AS ingestion_latency_sec
FROM {GOLD}.fact_online_orders o
LEFT JOIN {GOLD}.dim_store s ON o.store_id = s.store_id
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.online_order_items_live
COMMENT 'Near-real-time online order line items enriched with product hierarchy and store names.'
AS
SELECT
  l.order_id                                            AS order_id,
  l.order_date                                          AS order_date,
  l.event_time                                          AS ordered_at,
  l.sales_region                                        AS sales_region,
  s.store_name                                          AS store_name,
  l.customer_id                                         AS customer_id,
  p.product_family                                      AS product_family,
  p.product_category                                    AS product_category,
  p.product_brand                                       AS brand_name,
  p.product_name                                        AS product_name,
  l.quantity                                            AS units_ordered,
  l.unit_price                                          AS unit_price,
  l.line_gross_amount                                   AS line_gross_revenue
FROM {GOLD}.fact_online_order_lines l
LEFT JOIN {GOLD}.dim_product p ON l.product_id = p.product_id
LEFT JOIN {GOLD}.dim_store   s ON l.store_id   = s.store_id
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.realtime_order_pulse
COMMENT '1-minute windowed live online order throughput and revenue separated by currency and active vs cancelled status.'
AS
SELECT
  window_start                                          AS window_start,
  window_end                                            AS window_end,
  sales_region                                          AS sales_region,
  payment_method                                        AS payment_method,
  payment_currency                                      AS currency_code,
  orders_per_minute                                     AS total_orders_per_min,
  active_orders_per_minute                              AS active_orders_per_min,
  cancelled_orders_per_minute                           AS cancelled_orders_per_min,
  active_customers                                      AS active_customers,
  units_ordered                                         AS units_ordered,
  revenue_per_minute                                    AS active_revenue_per_min,
  cancelled_revenue_per_minute                          AS cancelled_revenue_per_min,
  latest_event_time                                     AS latest_order_time,
  avg_latency_sec                                       AS avg_latency_sec
FROM {GOLD}.gold_realtime_order_metrics
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {SEMANTIC}.store_inventory_health
COMMENT 'Current store-level inventory health, stock-on-hand levels, and restock/low-stock alerts enriched with store and product details.'
AS
SELECT
  inv.sales_region                                      AS sales_region,
  s.sales_district                                      AS sales_district,
  s.store_name                                          AS store_name,
  s.store_city                                          AS store_city,
  s.store_state                                         AS store_state,
  inv.warehouse_code                                    AS warehouse_code,
  p.product_family                                      AS product_family,
  p.product_category                                    AS product_category,
  p.product_brand                                       AS brand_name,
  p.product_name                                        AS product_name,
  p.is_perishable                                       AS is_perishable,
  inv.current_stock_on_hand                             AS current_stock_on_hand,
  inv.net_quantity_change                               AS net_stock_change,
  inv.latest_event_type                                 AS latest_inventory_event,
  inv.inventory_event_count                             AS inventory_event_count,
  inv.stock_status                                      AS stock_status,
  inv.last_updated_event_time                           AS last_updated_at
FROM {GOLD}.gold_inventory_status inv
LEFT JOIN {GOLD}.dim_product p ON inv.product_id = p.product_id
LEFT JOIN {GOLD}.dim_store   s ON inv.store_id   = s.store_id
""")

# COMMAND ----------

# COMMAND ----------
# Cell 6: Grant Business Persona Access & Verify Zero Fan-Out

# Reapply the approved DEV view grants after refreshing the views.
if SEMANTIC.lower() == "maven_dev.semantic":
    regional_views = [
        "sales_transactions",
        "regional_revenue_summary",
        "returns_detail",
        "monthly_returns_summary",
        "store_inventory_health",
    ]
    executive_views = regional_views + ["customer_lifetime_value", "category_profit_summary"]
    approved_views = {
        "regional_managers_north": regional_views,
        "regional_managers_south": regional_views,
        "executives": executive_views,
        "data_analysts": executive_views + ["customer_profiles"],
    }

    # PII authorization controls masking. Read access comes from the business role.
    for group in [*approved_views, "pii_authorized"]:
        spark.sql(f"REVOKE SELECT ON SCHEMA {SEMANTIC} FROM `{group}`")

    spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {SEMANTIC} TO `data_engineers`")
    for group, views in approved_views.items():
        spark.sql(f"GRANT USE SCHEMA ON SCHEMA {SEMANTIC} TO `{group}`")
        for view in views:
            spark.sql(f"GRANT SELECT ON VIEW {SEMANTIC}.{view} TO `{group}`")
else:
    # Preserve the existing setup outside the DEV schema.
    PERSONA_GROUPS = [
        "executives",
        "regional_managers_north",
        "regional_managers_south",
        "data_analysts",
        "pii_authorized",
        "data_engineers",
    ]

    for group in PERSONA_GROUPS:
        spark.sql(f"GRANT USE SCHEMA ON SCHEMA {SEMANTIC} TO `{group}`")
        spark.sql(f"GRANT SELECT ON SCHEMA {SEMANTIC} TO `{group}`")

# SHOW VIEWS requires setting catalog context first instead of passing catalog.schema
SEMANTIC_SCHEMA_NAME = SEMANTIC.split(".")[-1]
spark.sql(f"USE CATALOG {CATALOG}")
display(spark.sql(f"SHOW VIEWS IN {SEMANTIC_SCHEMA_NAME}"))

display(spark.sql(f"""
SELECT
  (SELECT COUNT(*) FROM {GOLD}.fact_sales)                       AS gold_fact_sales,
  (SELECT COUNT(*) FROM {SEMANTIC}.sales_transactions)           AS sem_sales_transactions,
  (SELECT COUNT(*) FROM {GOLD}.dim_customer WHERE is_current)    AS gold_active_customers,
  (SELECT COUNT(*) FROM {SEMANTIC}.customer_profiles)            AS sem_customer_profiles,
  (SELECT COUNT(*) FROM {GOLD}.fact_online_orders)               AS gold_online_orders,
  (SELECT COUNT(*) FROM {SEMANTIC}.online_orders_live)           AS sem_online_orders_live,
  (SELECT COUNT(*) FROM {GOLD}.gold_inventory_status)            AS gold_inventory_rows,
  (SELECT COUNT(*) FROM {SEMANTIC}.store_inventory_health)       AS sem_inventory_rows
"""))