# Databricks notebook source
# ==============================================================================
# Cell 1: Widgets, ADLS Raw Paths & SCD Type 2 Constants
# ==============================================================================
from collections import defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal
from pymongo import MongoClient, UpdateOne
from pyspark.sql import functions as F

dbutils.widgets.dropdown("env", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("storage_account", "adlscap1", "ADLS Storage Account")
dbutils.widgets.text("container", "capstone", "ADLS Container")
dbutils.widgets.text("secret_scope", "maven_cap", "Key Vault Secret Scope")
dbutils.widgets.text("mongo_db", "maven_market", "MongoDB Database")
dbutils.widgets.text("num_scd2_customers", "25", "Customers with 3 SCD2 Versions (V1/V2/V3)")
dbutils.widgets.dropdown(
    "seed_mode",
    "initial_with_history",
    ["initial_with_history", "add_incremental_v4"],
    "Seed Mode",
)

ENV                = dbutils.widgets.get("env").strip().lower()
STORAGE_ACCOUNT    = dbutils.widgets.get("storage_account").strip()
CONTAINER          = dbutils.widgets.get("container").strip()
SECRET_SCOPE       = dbutils.widgets.get("secret_scope").strip()
MONGO_DB           = dbutils.widgets.get("mongo_db").strip()
NUM_SCD2_CUSTOMERS = int(dbutils.widgets.get("num_scd2_customers").strip())
SEED_MODE          = dbutils.widgets.get("seed_mode").strip()
CATALOG_NAME       = f"maven_{ENV}"

assert ENV in {"dev", "test", "prod"}, f"Invalid env '{ENV}'. Must be dev, test, or prod."
assert SEED_MODE in {"initial_with_history", "add_incremental_v4"}, f"Invalid seed_mode '{SEED_MODE}'."

# Exact ADLS paths matching capstone/{env}/landing/raw/{customers,products}
ABFSS_LANDING_RAW  = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{ENV}/landing/raw"
CUSTOMERS_CSV_PATH = f"{ABFSS_LANDING_RAW}/customers/"
PRODUCTS_CSV_PATH  = f"{ABFSS_LANDING_RAW}/products/"

# SCD Type 2 version timestamps aligned to 2024-2026 fact tables
V1_TS = "2024-01-01T00:00:00+00:00"
V2_TS = "2025-03-01T00:00:00+00:00"
V3_TS = "2026-02-01T00:00:00+00:00"

CARD_PROGRESSION = {
    "Normal":   ("Silver",   "Golden"),
    "Bronze":   ("Silver",   "Golden"),
    "Silver":   ("Golden",   "Platinum"),
    "Golden":   ("Platinum", "Diamond"),
    "Platinum": ("Diamond",  "VIP"),
}

V2_CITY_COUNTRY = [
    ("Seattle",   "USA"),
    ("Vancouver", "Canada"),
    ("Monterrey", "Mexico"),
    ("Portland",  "USA"),
    ("Toronto",   "Canada"),
]

V3_CITY_COUNTRY = [
    ("Austin",      "USA"),
    ("Calgary",     "Canada"),
    ("Guadalajara", "Mexico"),
    ("San Diego",   "USA"),
    ("Montreal",    "Canada"),
]

# COMMAND ----------

# ==============================================================================
# Cell 2: BSON Sanitizer & Multi-Year Customer Picker
# ==============================================================================
def sanitize_for_mongo(record: dict) -> dict:
    """Converts Spark DateType (datetime.date) and DecimalType values into BSON-safe types."""
    clean = {}
    for k, v in record.items():
        if isinstance(v, datetime):
            clean[k] = v.isoformat()
        elif isinstance(v, date):
            clean[k] = v.isoformat()  # e.g., "1961-08-26"
        elif isinstance(v, Decimal):
            clean[k] = float(v)
        else:
            clean[k] = v
    return clean


def pick_multi_year_customer_ids(limit_n: int):
    pos_tbl = f"{CATALOG_NAME}.bronze.brz_pos_transactions"
    if spark.catalog.tableExists(pos_tbl):
        try:
            df_pos = (
                spark.table(pos_tbl)
                .filter(F.col("customer_id").isNotNull() & F.col("transaction_date").isNotNull())
                .withColumn(
                    "tx_year",
                    F.year(
                        F.coalesce(
                            F.to_date("transaction_date", "yyyy-MM-dd"),
                            F.to_date("transaction_date", "M/d/yyyy"),
                        )
                    ),
                )
                .filter(F.col("tx_year").isin([2024, 2025, 2026]))
                .groupBy("customer_id")
                .agg(
                    F.countDistinct("tx_year").alias("active_years"),
                    F.count("*").alias("tx_cnt"),
                )
                .orderBy(F.col("active_years").desc(), F.col("tx_cnt").desc(), F.col("customer_id").asc())
                .limit(limit_n)
            )
            picked = [int(r["customer_id"]) for r in df_pos.collect()]
            if picked:
                print(f"Selected {len(picked)} multi-year active customers from {pos_tbl}.")
                return picked
        except Exception as exc:
            print(f"Fallback to default customer_id order ({exc}).")
    return []

# COMMAND ----------

# ==============================================================================
# Cell 3: Seed MongoDB Atlas (Initial V1/V2/V3 History or Incremental V4 CDC)
# ==============================================================================
mongo_uri = dbutils.secrets.get(scope=SECRET_SCOPE, key="mongodb-atlas-uri")
client = MongoClient(mongo_uri)
client.admin.command("ping")
db = client[MONGO_DB]

try:
    if SEED_MODE == "initial_with_history":
        # ----------------------------------------------------------------------
        # A. READ CUSTOMERS CSV FROM ADLS & ADD SYNTHETIC PII / RLS / V1_TS
        # ----------------------------------------------------------------------
        df_cust_raw = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(CUSTOMERS_CSV_PATH)
        )
        cust_rows = sorted(
            [sanitize_for_mongo(r.asDict()) for r in df_cust_raw.collect()],
            key=lambda d: int(d["customer_id"]),
        )

        v1_docs = []
        v1_docs_by_cid = {}

        for idx, row in enumerate(cust_rows, start=1):
            cid = int(row["customer_id"])
            fname = str(row.get("first_name") or f"Customer{idx}").strip()
            lname = str(row.get("last_name") or "User").strip()
            country = str(row.get("customer_country") or "USA").strip()

            v1_doc = {
                **row,
                "customer_id": cid,
                "customer_name": f"{fname} {lname}".strip(),
                "email": f"cust{idx}.synthetic@mavenmarket.test",
                "phone": f"+1-555-{100 + (idx % 899):03d}-{1000 + (idx % 8999):04d}",
                "region": country,       # Synced with store_country (USA, Canada, Mexico) for RLS
                "updated_at": V1_TS,     # Baseline 2024-01-01 watermark for SCD2
            }
            v1_docs.append(v1_doc)
            v1_docs_by_cid[cid] = v1_doc

        # ----------------------------------------------------------------------
        # B. BUILD V2 (2025) & V3 (2026) VERSIONS FOR SCD TYPE 2 DEMO
        # ----------------------------------------------------------------------
        target_cids = [
            cid for cid in pick_multi_year_customer_ids(NUM_SCD2_CUSTOMERS)
            if cid in v1_docs_by_cid
        ]
        if len(target_cids) < NUM_SCD2_CUSTOMERS:
            remaining = [cid for cid in sorted(v1_docs_by_cid.keys()) if cid not in set(target_cids)]
            target_cids.extend(remaining[: NUM_SCD2_CUSTOMERS - len(target_cids)])

        scd2_history_docs = []
        audit_rows = []

        for idx, cid in enumerate(target_cids):
            v1 = v1_docs_by_cid[cid]
            v1_card = str(v1.get("member_card") or "Normal").strip()
            v2_card, v3_card = CARD_PROGRESSION.get(v1_card, ("Silver", "Golden"))
            v2_city, v2_country = V2_CITY_COUNTRY[idx % len(V2_CITY_COUNTRY)]
            v3_city, v3_country = V3_CITY_COUNTRY[idx % len(V3_CITY_COUNTRY)]

            v2_doc = {
                **v1,
                "member_card": v2_card,
                "customer_city": v2_city,
                "customer_country": v2_country,
                "region": v2_country,
                "updated_at": V2_TS,
            }
            v3_doc = {
                **v1,
                "member_card": v3_card,
                "customer_city": v3_city,
                "customer_country": v3_country,
                "region": v3_country,
                "updated_at": V3_TS,
            }
            scd2_history_docs.extend([v2_doc, v3_doc])

            audit_rows.append((
                cid,
                v1_card, v1.get("customer_city"), V1_TS,
                v2_card, v2_city,                 V2_TS,
                v3_card, v3_city,                 V3_TS,
            ))

        # ----------------------------------------------------------------------
        # C. READ PRODUCTS CSV FROM ADLS & ADD BASELINE updated_at
        # ----------------------------------------------------------------------
        df_prod_raw = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(PRODUCTS_CSV_PATH)
        )
        prod_docs = []
        for r in df_prod_raw.collect():
            row = sanitize_for_mongo(r.asDict())
            row["product_id"] = int(row["product_id"])
            row["updated_at"] = V1_TS
            prod_docs.append(row)

        # ----------------------------------------------------------------------
        # D. IDEMPOTENT RESET & BULK INSERT INTO MONGODB ATLAS
        # ----------------------------------------------------------------------
        db["customers"].delete_many({})
        db["products"].delete_many({})

        all_customer_docs = v1_docs + scd2_history_docs
        db["customers"].insert_many(all_customer_docs, ordered=False)
        db["products"].insert_many(prod_docs, ordered=False)

        # Indexes for fast incremental watermark queries in mongodb_ingest
        db["customers"].create_index([("updated_at", 1), ("customer_id", 1)])
        db["products"].create_index([("updated_at", 1), ("product_id", 1)])

        print(
            f"Loaded {len(v1_docs)} V1 customers + {len(scd2_history_docs)} V2/V3 SCD2 versions "
            f"= {len(all_customer_docs)} total documents into '{MONGO_DB}.customers'."
        )
        print(f"Loaded {len(prod_docs)} product documents into '{MONGO_DB}.products'.")

        display(
            spark.createDataFrame(
                audit_rows,
                [
                    "customer_id",
                    "v1_card", "v1_city", "v1_updated_at",
                    "v2_card", "v2_city", "v2_updated_at",
                    "v3_card", "v3_city", "v3_updated_at",
                ],
            )
        )

    elif SEED_MODE == "add_incremental_v4":
        now_iso = datetime.now(timezone.utc).isoformat()
        sample_v3 = list(db["customers"].find({"updated_at": V3_TS}).limit(3))
        inc_docs = []

        for doc in sample_v3:
            v4_doc = {k: v for k, v in doc.items() if k != "_id"}
            v4_doc["member_card"] = "Platinum" if doc.get("member_card") != "Platinum" else "Diamond"
            v4_doc["customer_city"] = "Denver"
            v4_doc["customer_country"] = "USA"
            v4_doc["region"] = "USA"
            v4_doc["updated_at"] = now_iso
            inc_docs.append(v4_doc)

        max_doc = db["customers"].find_one({"customer_id": {"$exists": True}}, sort=[("customer_id", -1)])
        next_cid = int(max_doc["customer_id"]) + 1 if max_doc else 100001
        inc_docs.append({
            "customer_id": next_cid,
            "first_name": "Aarav",
            "last_name": "Sharma",
            "customer_name": "Aarav Sharma",
            "email": f"aarav.sharma.{next_cid}@mavenmarket.test",
            "phone": "+1-555-810-4201",
            "customer_city": "San Diego",
            "customer_country": "USA",
            "region": "USA",
            "member_card": "Golden",
            "updated_at": now_iso,
        })

        db["customers"].insert_many(inc_docs)
        print(
            f"Inserted {len(inc_docs)} incremental CDC documents (3 V4 updates + 1 new customer_id={next_cid}) "
            f"at updated_at={now_iso}."
        )
finally:
    client.close()