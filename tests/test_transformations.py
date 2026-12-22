# Databricks notebook source
# Post-Deployment Smoke Tests for Maven Market Lakehouse (M-115, M-135)

if "dbutils" in globals():
    dbutils.widgets.text("catalog", "maven_dev", "Target Unity Catalog")
    CATALOG = dbutils.widgets.get("catalog").strip() or "maven_dev"
else:
    CATALOG = "maven_dev"

if "spark" in globals():
    from pyspark.sql import functions as F

    required_objects = [
        f"{CATALOG}.gold.dim_region",
        f"{CATALOG}.gold.dim_store",
        f"{CATALOG}.gold.dim_product",
        f"{CATALOG}.gold.dim_customer",
        f"{CATALOG}.gold.fact_sales",
        f"{CATALOG}.gold.fact_returns",
        f"{CATALOG}.gold.gold_customer_analytics",
        f"{CATALOG}.semantic.sales_transactions",
    ]

    for full_name in required_objects:
        assert spark.catalog.tableExists(full_name), f"Smoke test failed: missing {full_name}"
        assert spark.table(full_name).limit(1).count() > 0, f"Smoke test failed: {full_name} is empty"
        print(f"[PASS] {full_name} exists and is non-empty")

    neg_sales = (
        spark.table(f"{CATALOG}.gold.fact_sales")
        .filter(F.col("net_sales") < 0)
        .limit(1)
        .count()
    )
    assert neg_sales == 0, "Smoke test failed: negative net_sales found in gold.fact_sales"
    print(f"[PASS] Post-deploy smoke tests passed for catalog '{CATALOG}'")