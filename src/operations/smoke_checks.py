# Databricks notebook source
# ==============================================================================
# POST-DEPLOY READ-ONLY SMOKE CHECKS (DEV / TEST / PROD)
# Verifies UC schemas, core Bronze/Silver/Gold tables, non-empty counts,
# null-key integrity, and pre- vs. post-explode streaming reconciliation.
# ==============================================================================
import json
from datetime import datetime, timezone
from pyspark.sql import functions as F

dbutils.widgets.dropdown("env", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("catalog", "", "Catalog Override (defaults to maven_<env>)")

ENV = dbutils.widgets.get("env").strip().lower()
assert ENV in {"dev", "test", "prod"}, f"Invalid env '{ENV}'. Must be dev, test, or prod."

CATALOG = dbutils.widgets.get("catalog").strip() or f"maven_{ENV}"
RUN_TS = datetime.now(timezone.utc).isoformat()

print(f"Running post-deploy smoke checks | ENV={ENV} | CATALOG={CATALOG} | TS={RUN_TS}")

# COMMAND ----------

# 1. Configuration: required schemas and core tables
REQUIRED_SCHEMAS = ["bronze", "silver", "gold", "operations"]

REQUIRED_TABLES = [
    # Bronze (ADLS CSV/JSON, MongoDB, Kafka)
    f"{CATALOG}.bronze.brz_stores",
    f"{CATALOG}.bronze.brz_regions",
    f"{CATALOG}.bronze.brz_pos_transactions",
    f"{CATALOG}.bronze.brz_returns",
    f"{CATALOG}.bronze.brz_mongo_customers",
    f"{CATALOG}.bronze.brz_mongo_products",
    f"{CATALOG}.bronze.brz_kafka_online_orders",
    f"{CATALOG}.bronze.brz_kafka_inventory",
    # Silver (Batch + Streaming)
    f"{CATALOG}.silver.silver_stores",
    f"{CATALOG}.silver.silver_products",
    f"{CATALOG}.silver.silver_customers_scd2",
    f"{CATALOG}.silver.silver_transactions",
    f"{CATALOG}.silver.silver_returns",
    f"{CATALOG}.silver.silver_order_headers",
    f"{CATALOG}.silver.silver_order_lines",
    f"{CATALOG}.silver.silver_inventory_events",
    # Gold (Core Star Schema)
    f"{CATALOG}.gold.fact_sales",
    f"{CATALOG}.gold.fact_returns",
]

# Tables that must exist and have > 0 rows after an orchestrator run
NON_EMPTY_TABLES = [
    f"{CATALOG}.bronze.brz_pos_transactions",
    f"{CATALOG}.bronze.brz_mongo_customers",
    f"{CATALOG}.bronze.brz_mongo_products",
    f"{CATALOG}.silver.silver_transactions",
    f"{CATALOG}.silver.silver_customers_scd2",
    f"{CATALOG}.silver.silver_products",
    f"{CATALOG}.gold.fact_sales",
]

checks = []


def record_check(name: str, passed: bool, detail: str):
    status = "PASS" if passed else "FAIL"
    checks.append({"check": name, "status": status, "detail": detail})
    print(f"[{status}] {name}: {detail}")


# COMMAND ----------

# 2. Verify Unity Catalog schemas exist
existing_schemas = {
    row["databaseName"].lower()
    for row in spark.sql(f"SHOW SCHEMAS IN `{CATALOG}`").collect()
}
for schema in REQUIRED_SCHEMAS:
    record_check(
        f"schema_exists:{CATALOG}.{schema}",
        schema in existing_schemas,
        "Found" if schema in existing_schemas else "Missing schema",
    )

# 3. Verify required tables exist and check row counts
for tbl in REQUIRED_TABLES:
    exists = spark.catalog.tableExists(tbl)
    if not exists:
        record_check(f"table_exists:{tbl}", False, "Table does not exist")
        continue

    row_count = spark.table(tbl).count()
    if tbl in NON_EMPTY_TABLES:
        record_check(
            f"table_non_empty:{tbl}",
            row_count > 0,
            f"row_count={row_count:,}",
        )
    else:
        record_check(
            f"table_readable:{tbl}",
            row_count >= 0,
            f"row_count={row_count:,}",
        )

# COMMAND ----------

# 4. Verify streaming pre-explode vs. post-explode reconciliation (no revenue multiplication)
headers_tbl = f"{CATALOG}.silver.silver_order_headers"
lines_tbl = f"{CATALOG}.silver.silver_order_lines"

if spark.catalog.tableExists(headers_tbl) and spark.catalog.tableExists(lines_tbl):
    hdr = spark.table(headers_tbl).agg(
        F.coalesce(F.sum("order_gross_amount"), F.lit(0.0)).alias("gross"),
        F.coalesce(F.sum("order_total_qty"), F.lit(0)).alias("qty"),
    ).collect()[0]

    ln = spark.table(lines_tbl).agg(
        F.coalesce(F.sum("line_gross_amount"), F.lit(0.0)).alias("gross"),
        F.coalesce(F.sum("quantity"), F.lit(0)).alias("qty"),
    ).collect()[0]

    gross_diff = abs(float(hdr["gross"]) - float(ln["gross"]))
    qty_diff = abs(int(hdr["qty"]) - int(ln["qty"]))

    record_check(
        "reconcile_order_gross_amount",
        gross_diff <= 0.05,
        f"headers={hdr['gross']:.2f}, lines={ln['gross']:.2f}, diff={gross_diff:.2f}",
    )
    record_check(
        "reconcile_order_quantity",
        qty_diff == 0,
        f"headers={hdr['qty']}, lines={ln['qty']}, diff={qty_diff}",
    )

# 5. Verify no null primary keys in core Silver order headers
if spark.catalog.tableExists(headers_tbl):
    null_pk_cnt = (
        spark.table(headers_tbl)
        .filter(F.col("event_id").isNull() | F.col("order_id").isNull())
        .count()
    )
    record_check(
        "silver_order_headers_null_pks",
        null_pk_cnt == 0,
        f"null_pk_rows={null_pk_cnt}",
    )

# COMMAND ----------

# 6. Final verdict (fail the Databricks Job task if any smoke check failed)
failed_checks = [c for c in checks if c["status"] == "FAIL"]

summary = {
    "env": ENV,
    "catalog": CATALOG,
    "run_ts": RUN_TS,
    "total_checks": len(checks),
    "passed": len(checks) - len(failed_checks),
    "failed": len(failed_checks),
    "failures": failed_checks,
}

display(spark.createDataFrame(checks))

if failed_checks:
    raise AssertionError(
        f"Post-deploy smoke checks failed ({len(failed_checks)}/{len(checks)}): "
        + "; ".join(f"{c['check']} ({c['detail']})" for c in failed_checks)
    )

print(f"All {len(checks)} post-deploy smoke checks PASSED for {CATALOG}.")
dbutils.notebook.exit(json.dumps(summary))