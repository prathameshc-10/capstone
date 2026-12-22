# Databricks notebook source
# ==============================================================================
# Cell 1: Widgets, Separated ADLS Landing Paths & Volume Controls
# ==============================================================================
import csv
import io
import json
import random
import uuid
from datetime import date, datetime, timedelta, timezone
from pyspark.sql import functions as F

dbutils.widgets.dropdown("env", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("storage_account", "adlscap1", "ADLS Storage Account")
dbutils.widgets.text("container", "capstone", "ADLS Container")
dbutils.widgets.text("secret_scope", "maven_cap", "Key Vault Secret Scope")

ENV             = dbutils.widgets.get("env").strip().lower()
STORAGE_ACCOUNT = dbutils.widgets.get("storage_account").strip()
CONTAINER       = dbutils.widgets.get("container").strip()
SECRET_SCOPE    = dbutils.widgets.get("secret_scope").strip()
CATALOG_NAME    = f"maven_{ENV}"

assert ENV in {"dev", "test", "prod"}, f"Invalid env '{ENV}'. Must be one of: dev, test, prod."

# Separated landing zone roots
ABFSS_LANDING           = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{ENV}/landing"
ABFSS_LANDING_RAW       = f"{ABFSS_LANDING}/raw"        # Read-Only: stores & regions
ABFSS_LANDING_SYNTHETIC = f"{ABFSS_LANDING}/synthetic"  # Read/Write: all 6 synthetic datasets
ABFSS_LANDING_MONGODB   = f"{ABFSS_LANDING}/mongodb"    # Landed MongoDB extracts

STORES_SOURCE = f"{ABFSS_LANDING_RAW}/stores/"

print(f"ENV={ENV} | RAW={ABFSS_LANDING_RAW} | SYNTHETIC={ABFSS_LANDING_SYNTHETIC}")

# Target years & volume controls
TARGET_YEARS          = [2024, 2025, 2026]
TXNS_PER_YEAR         = 15000   # Valid transactions per year (45,000 total across 2024-2026)
RETURNS_TOTAL         = 4500    # Valid returns across 2024-2026
NUM_AMENDMENTS        = 150     # Valid order amendments across 2024-2026

# Garbage seeding controls (for Silver quarantine tables)
GARBAGE_TXNS_PER_YEAR = 150     # Seeded into each yearly transactions CSV
GARBAGE_RETURNS_COUNT = 120     # Seeded into returns CSV
GARBAGE_AMENDMENTS    = 30      # Seeded into order_amendments JSONL

# Promotions aligned to 2024-2026
PROMO_CATALOG = [
    ("PROMO_001", "WELCOME10",   "New Customer Welcome 10%",    "PERCENTAGE", 10.0, 20.0,  "ALL",    "2024-01-01", "2026-12-31", True),
    ("PROMO_002", "FESTIVE",     "Festive Season Special",      "PERCENTAGE", 15.0, 50.0,  "ALL",    "2024-10-01", "2026-12-31", True),
    ("PROMO_003", "LOYALTY",     "Gold & Silver Member Reward", "PERCENTAGE", 12.0, 30.0,  "ALL",    "2024-01-01", "2026-12-31", True),
    ("PROMO_004", "SUMMER15",    "Summer Fresh Savings",        "PERCENTAGE", 15.0, 40.0,  "USA",    "2024-05-01", "2026-08-31", True),
    ("PROMO_005", "BOGO50",      "Buy One Get One 50% Off",     "BOGO",       25.0, 15.0,  "ALL",    "2024-01-01", "2026-12-31", True),
    ("PROMO_006", "FLASH20",     "24-Hour Flash Sale",          "PERCENTAGE", 20.0, 60.0,  "Canada", "2024-01-01", "2026-12-31", True),
    ("PROMO_007", "MEMBER5",     "Member Flat 5% Off",          "PERCENTAGE",  5.0, 10.0,  "ALL",    "2024-01-01", "2026-12-31", True),
    ("PROMO_008", "HOLIDAY25",   "Holiday Mega Discount",       "PERCENTAGE", 25.0, 100.0, "ALL",    "2024-11-15", "2026-12-31", True),
    ("PROMO_009", "CLEARANCE30", "End of Season Clearance",     "PERCENTAGE", 30.0, 25.0,  "Mexico", "2024-01-01", "2025-12-31", False),
    ("PROMO_010", "WEEKEND12",   "Weekend Basket Bonus",        "PERCENTAGE", 12.0, 35.0,  "ALL",    "2024-01-01", "2026-12-31", True),
]

PRODUCT_TAXONOMY = [
    ("Drink",          "Beverages",        "Juices & Drinks",     "Regular",      True),
    ("Drink",          "Beverages",        "Soft Drinks",         "Diet",         False),
    ("Food",           "Dairy",            "Dairy Products",      "Chilled",      True),
    ("Food",           "Baked Goods",      "Bakery",              "Fresh Baked",  True),
    ("Food",           "Snacks",           "Snack Foods",         "Packaged",     False),
    ("Food",           "Deli & Meat",      "Meat & Seafood",      "Fresh/Canned", True),
    ("Food",           "Produce",          "Fruits & Vegetables", "Fresh",        True),
    ("Food",           "Pantry",           "Grocery Staples",     "Dry Goods",    False),
    ("Non-Consumable", "Health & Hygiene", "Personal Care",       "Standard",     False),
    ("Non-Consumable", "Household",        "Cleaning & Supplies", "Standard",     False),
]

COUNTRY_CURRENCY = {"USA": "USD", "Canada": "CAD", "Mexico": "MXN"}

# COMMAND ----------

# ==============================================================================
# Cell 2: Load Synced Reference Keys (Bronze -> ADLS MongoDB -> Atlas Fallback)
# ==============================================================================
def fmt_mdy(d: date) -> str:
    """Formats dates as M/D/YYYY (no leading zeros) to match MavenMarket CSV files."""
    return f"{d.month}/{d.day}/{d.year}"


def load_reference_keys():
    # 1. Stores from Read-Only raw/stores/
    stores = [
        {
            "store_id": int(r["store_id"]),
            "region_id": int(r["region_id"]),
            "region": str(r["store_country"]).strip(),
        }
        for r in spark.read.option("header", "true").option("inferSchema", "true")
                 .csv(STORES_SOURCE)
                 .select("store_id", "region_id", "store_country")
                 .dropna().collect()
    ]

    product_ids, customer_ids, key_source = [], [], None

    # Priority 1: Bronze MongoDB Delta tables
    try:
        product_ids = sorted(
            int(r["product_id"])
            for r in spark.table(f"{CATALOG_NAME}.bronze.brz_mongo_products")
                     .select("product_id").dropna().distinct().collect()
        )
        customer_ids = sorted(
            int(r["customer_id"])
            for r in spark.table(f"{CATALOG_NAME}.bronze.brz_mongo_customers")
                     .select("customer_id").dropna().distinct().collect()
        )
        key_source = f"{CATALOG_NAME}.bronze"
    except Exception as e:
        print(f"  [Info] Bronze Mongo tables unavailable ({type(e).__name__}); trying ADLS mongodb/...")

    # Priority 2: Landed MongoDB NDJSON batches in {ENV}/landing/mongodb/batch_*/
    if not product_ids or not customer_ids:
        try:
            product_ids = sorted(
                int(r["product_id"])
                for r in spark.read.option("recursiveFileLookup", "true")
                         .json(f"{ABFSS_LANDING_MONGODB}/products/")
                         .select("product_id").dropna().distinct().collect()
            )
            customer_ids = sorted(
                int(r["customer_id"])
                for r in spark.read.option("recursiveFileLookup", "true")
                         .json(f"{ABFSS_LANDING_MONGODB}/customers/")
                         .select("customer_id").dropna().distinct().collect()
            )
            key_source = f"{ABFSS_LANDING_MONGODB}"
        except Exception as e:
            print(f"  [Info] ADLS mongodb/ unavailable ({type(e).__name__}); trying MongoDB Atlas directly...")

    # Priority 3: Read directly from MongoDB Atlas (works on a freshly wiped container)
    if not product_ids or not customer_ids:
        try:
            from pymongo import MongoClient
            mongo_uri = dbutils.secrets.get(scope=SECRET_SCOPE, key="mongodb-atlas-uri")
            client = MongoClient(mongo_uri)
            try:
                db = client["maven_market"]
                product_ids = sorted({
                    int(doc["product_id"])
                    for doc in db["products"].find({}, {"product_id": 1})
                    if doc.get("product_id") is not None
                })
                customer_ids = sorted({
                    int(doc["customer_id"])
                    for doc in db["customers"].find({}, {"customer_id": 1})
                    if doc.get("customer_id") is not None
                })
                key_source = "MongoDB Atlas (maven_market)"
            finally:
                client.close()
        except Exception as e:
            print(f"  [Info] MongoDB Atlas fallback unavailable ({type(e).__name__}: {e})")

    assert len(stores) > 0 and len(product_ids) > 0 and len(customer_ids) > 0, (
        f"Reference keys are empty! Stores={len(stores)}, Products={len(product_ids)}, Customers={len(customer_ids)}. "
        f"Verify {STORES_SOURCE} exists and either Bronze, {ABFSS_LANDING_MONGODB}, or MongoDB Atlas is reachable."
    )
    print(
        f"Loaded keys from {key_source} -> "
        f"Stores: {len(stores)}, Products: {len(product_ids)}, Customers: {len(customer_ids)}"
    )
    return stores, product_ids, customer_ids


stores, product_ids, customer_ids = load_reference_keys()
store_ids = [s["store_id"] for s in stores]

# COMMAND ----------

# ==============================================================================
# Cell 3: Row-by-Row Valid & Quarantine-Garbage Dataset Generators
# ==============================================================================
def yield_calendar_rows(years):
    start_d = date(min(years), 1, 1)
    end_d   = date(max(years), 12, 31)
    curr = start_d
    while curr <= end_d:
        yield {"date": fmt_mdy(curr)}
        curr += timedelta(days=1)


def build_garbage_transaction(year: int) -> dict:
    mode = random.choice([
        "null_date",
        "bad_date_format",
        "stock_after_txn",
        "negative_or_zero_qty",
        "non_numeric_qty",
        "null_foreign_keys",
        "invalid_negative_ids",
    ])
    d = date(year, random.randint(1, 12), random.randint(1, 28))
    base = {
        "transaction_date": fmt_mdy(d),
        "stock_date": fmt_mdy(d - timedelta(days=random.randint(1, 7))),
        "product_id": random.choice(product_ids),
        "customer_id": random.choice(customer_ids),
        "store_id": random.choice(store_ids),
        "quantity": random.randint(1, 5),
    }

    if mode == "null_date":
        base["transaction_date"] = ""
    elif mode == "bad_date_format":
        base["transaction_date"] = random.choice(["99/99/2025", "NOT_A_DATE", f"{year}-13-45"])
    elif mode == "stock_after_txn":
        base["stock_date"] = fmt_mdy(d + timedelta(days=random.randint(5, 30)))
    elif mode == "negative_or_zero_qty":
        base["quantity"] = random.choice([0, -1, -5, -99])
    elif mode == "non_numeric_qty":
        base["quantity"] = random.choice(["THREE", "NaN", "INVALID"])
    elif mode == "null_foreign_keys":
        key_to_blank = random.choice(["product_id", "customer_id", "store_id"])
        base[key_to_blank] = ""
    elif mode == "invalid_negative_ids":
        base["product_id"] = -10
        base["customer_id"] = -999
        base["store_id"] = -1
    return base


def yield_transaction_rows(year: int, num_valid: int, num_garbage: int):
    start_d  = date(year, 1, 1)
    end_d    = date(year, 12, 31)
    num_days = (end_d - start_d).days + 1

    qty_choices = [1, 2, 3, 4, 5, 6]
    qty_weights = [2.0, 22.0, 45.0, 27.0, 3.8, 0.2]

    rows = []
    for _ in range(num_valid):
        txn_d   = start_d + timedelta(days=random.randint(0, num_days - 1))
        stock_d = txn_d - timedelta(days=random.randint(1, 7))
        rows.append({
            "transaction_date": fmt_mdy(txn_d),
            "stock_date": fmt_mdy(stock_d),
            "product_id": random.choice(product_ids),
            "customer_id": random.choice(customer_ids),
            "store_id": random.choice(store_ids),
            "quantity": random.choices(qty_choices, weights=qty_weights, k=1)[0],
        })

    rows.sort(key=lambda r: datetime.strptime(r["transaction_date"], "%m/%d/%Y"))

    for _ in range(num_garbage):
        rows.insert(random.randint(0, len(rows)), build_garbage_transaction(year))

    for r in rows:
        yield r


def build_garbage_return(years) -> dict:
    mode = random.choice([
        "null_date",
        "bad_date_format",
        "negative_or_zero_qty",
        "non_numeric_qty",
        "null_keys",
        "invalid_negative_ids",
    ])
    yr = random.choice(years)
    d = date(yr, random.randint(1, 12), random.randint(1, 28))
    base = {
        "return_date": fmt_mdy(d),
        "product_id": random.choice(product_ids),
        "store_id": random.choice(store_ids),
        "quantity": 1,
    }

    if mode == "null_date":
        base["return_date"] = ""
    elif mode == "bad_date_format":
        base["return_date"] = random.choice(["13/45/2025", "BAD_RETURN_DATE", "00/00/2024"])
    elif mode == "negative_or_zero_qty":
        base["quantity"] = random.choice([0, -1, -4])
    elif mode == "non_numeric_qty":
        base["quantity"] = random.choice(["TWO", "NULL", "ERR"])
    elif mode == "null_keys":
        base[random.choice(["product_id", "store_id", "quantity"])] = ""
    elif mode == "invalid_negative_ids":
        base["product_id"] = -5
        base["store_id"] = -1
    return base


def yield_return_rows(years, num_valid: int, num_garbage: int):
    start_d  = date(min(years), 1, 1)
    end_d    = date(max(years), 12, 31)
    num_days = (end_d - start_d).days + 1

    rows = []
    for _ in range(num_valid):
        ret_d = start_d + timedelta(days=random.randint(0, num_days - 1))
        rows.append({
            "return_date": fmt_mdy(ret_d),
            "product_id": random.choice(product_ids),
            "store_id": random.choice(store_ids),
            "quantity": random.choices([1, 2], weights=[83, 17], k=1)[0],
        })

    rows.sort(key=lambda r: datetime.strptime(r["return_date"], "%m/%d/%Y"))

    for _ in range(num_garbage):
        rows.insert(random.randint(0, len(rows)), build_garbage_return(years))

    for r in rows:
        yield r


def build_garbage_amendment_line(years) -> str:
    bad_id = f"AMD-BAD-{uuid.uuid4().hex[:6].upper()}"
    ord_id = f"ORD-BAD-{uuid.uuid4().hex[:6].upper()}"
    yr = random.choice(years)
    ts = datetime(yr, random.randint(1, 12), random.randint(1, 28), tzinfo=timezone.utc).isoformat()

    mode = random.choice([
        "truncated_json",
        "non_json_text",
        "null_primary_keys",
        "type_mismatch",
        "invalid_business_rules",
    ])

    if mode == "truncated_json":
        return f'{{"amendment_id": "{bad_id}", "order_id": "{ord_id}", "total_adjustment_amount": -42.5'
    if mode == "non_json_text":
        return f"CORRUPT_AMENDMENT_RECORD::{bad_id}::NOT_VALID_JSON"
    if mode == "null_primary_keys":
        return json.dumps({
            "amendment_id": None,
            "order_id": None,
            "event_timestamp": ts,
            "amendment_type": "CANCEL_ORDER",
            "customer_id": None,
            "store_id": None,
            "amended_items": None,
            "total_adjustment_amount": -9999.99,
            "status": "APPROVED",
        })
    if mode == "type_mismatch":
        return json.dumps({
            "amendment_id": bad_id,
            "order_id": ord_id,
            "event_timestamp": "NOT_A_TIMESTAMP",
            "amendment_type": "QTY_UPDATE",
            "customer_id": "CUST_STR_ERR",
            "store_id": "STORE_INT_ERR",
            "region_id": "NAN",
            "amended_items": "NOT_AN_ARRAY",
            "total_adjustment_amount": "BAD_FLOAT",
            "status": "APPROVED",
        })
    return json.dumps({
        "amendment_id": bad_id,
        "order_id": ord_id,
        "event_timestamp": ts,
        "amendment_type": "UNKNOWN_AMENDMENT_TYPE",
        "amendment_reason": "Corrupted business rule",
        "customer_id": -999,
        "store_id": -1,
        "region_id": -1,
        "region": "MARS",
        "promo_id": "INVALID_PROMO",
        "promo_code": "FAKE99",
        "amended_items": [
            {
                "product_id": -5,
                "old_quantity": -1,
                "new_quantity": -3,
                "unit_price": -10.0,
                "line_adjustment_amount": -99999.0,
            }
        ],
        "total_adjustment_amount": -99999.0,
        "currency": "ZZZ",
        "requested_by": "UNKNOWN_ACTOR",
        "status": "INVALID_STATUS",
    })


def yield_order_amendment_lines(years, num_valid: int, num_garbage: int):
    amendment_types = [
        ("CANCEL_ORDER",     "Customer requested cancellation"),
        ("QTY_UPDATE",       "Customer modified item quantity"),
        ("ADD_ITEM",         "Added forgotten item before dispatch"),
        ("APPLY_PROMO",      "Retroactive promo code applied"),
        ("PRICE_ADJUSTMENT", "Price match adjustment"),
    ]
    start_dt = datetime(min(years), 1, 1, tzinfo=timezone.utc)
    end_dt   = datetime.now(timezone.utc)
    span_sec = int((end_dt - start_dt).total_seconds())

    lines = []
    for i in range(1, num_valid + 1):
        store = random.choice(stores)
        amend_type, reason = random.choice(amendment_types)
        sampled_pids = random.sample(product_ids, k=min(random.randint(1, 3), len(product_ids)))

        eligible_promos = [p for p in PROMO_CATALOG if p[6] in ("ALL", store["region"]) and p[9]]
        chosen_promo = random.choice(eligible_promos) if (amend_type == "APPLY_PROMO" and eligible_promos) else None

        if i > num_valid - 50:
            evt_dt = end_dt - timedelta(minutes=random.randint(1, 120))
        else:
            evt_dt = start_dt + timedelta(seconds=random.randint(0, span_sec))

        amended_items = []
        total_adj = 0.0
        for pid in sampled_pids:
            unit_price = round(random.uniform(0.75, 12.50), 2)
            old_qty = random.randint(1, 5)
            if amend_type == "CANCEL_ORDER":
                new_qty = 0
            elif amend_type == "ADD_ITEM":
                old_qty = 0
                new_qty = random.randint(1, 3)
            else:
                new_qty = max(1, old_qty + random.choice([-1, 1, 2]))

            line_adj = round((new_qty - old_qty) * unit_price, 2)
            total_adj += line_adj
            amended_items.append({
                "product_id": pid,
                "old_quantity": old_qty,
                "new_quantity": new_qty,
                "unit_price": unit_price,
                "line_adjustment_amount": line_adj,
            })

        record = {
            "amendment_id": f"AMD-{uuid.uuid4().hex[:10].upper()}",
            "order_id": f"ORD-{random.randint(100000, 999999)}",
            "event_timestamp": evt_dt.isoformat(),
            "amendment_type": amend_type,
            "amendment_reason": reason,
            "customer_id": random.choice(customer_ids),
            "store_id": store["store_id"],
            "region_id": store["region_id"],
            "region": store["region"],
            "promo_id": chosen_promo[0] if chosen_promo else None,
            "promo_code": chosen_promo[1] if chosen_promo else None,
            "amended_items": amended_items,
            "total_adjustment_amount": round(total_adj, 2),
            "currency": COUNTRY_CURRENCY.get(store["region"], "USD"),
            "requested_by": random.choice(["CUSTOMER", "SUPPORT_AGENT", "SYSTEM"]),
            "status": random.choices(["APPROVED", "PENDING", "REJECTED"], weights=[80, 15, 5])[0],
        }
        lines.append(json.dumps(record))

    for _ in range(num_garbage):
        lines.insert(random.randint(0, len(lines)), build_garbage_amendment_line(years))

    for line in lines:
        yield line


def yield_promotion_rows():
    for row in PROMO_CATALOG:
        yield {
            "promo_id": row[0],
            "promo_code": row[1],
            "promo_name": row[2],
            "promo_type": row[3],
            "discount_pct": row[4],
            "min_order_amount": row[5],
            "applicable_region": row[6],
            "start_date": row[7],
            "end_date": row[8],
            "is_active": row[9],
        }


def yield_product_family_rows(pids):
    for pid in pids:
        family, dept, cat, subcat, is_perishable = PRODUCT_TAXONOMY[pid % len(PRODUCT_TAXONOMY)]
        yield {
            "product_id": pid,
            "product_family": family,
            "product_department": dept,
            "product_category": cat,
            "product_subcategory": subcat,
            "is_perishable": is_perishable,
            "effective_date": "2024-01-01",
        }

# COMMAND ----------

# ==============================================================================
# Cell 4: Serverless-Safe In-Memory ADLS Writers & Synthetic Seeding Run
# ==============================================================================
def write_csv_and_upload(rows_gen, fieldnames, relative_path: str):
    abfss_target = f"{ABFSS_LANDING_SYNTHETIC}/{relative_path}"
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, lineterminator="\n")
    writer.writeheader()
    count = 0
    for row in rows_gen:
        writer.writerow(row)
        count += 1

    dbutils.fs.put(abfss_target, buf.getvalue(), overwrite=True)
    print(f"Uploaded {count:>6,} rows -> {abfss_target}")


def write_jsonl_and_upload(lines_gen, relative_path: str):
    abfss_target = f"{ABFSS_LANDING_SYNTHETIC}/{relative_path}"
    buf = io.StringIO()
    count = 0
    for line in lines_gen:
        buf.write(line + "\n")
        count += 1

    dbutils.fs.put(abfss_target, buf.getvalue(), overwrite=True)
    print(f"Uploaded {count:>6,} lines -> {abfss_target}")


# 1. Calendar (2024-2026)
write_csv_and_upload(
    rows_gen=yield_calendar_rows(TARGET_YEARS),
    fieldnames=["date"],
    relative_path="csv/calendar/MavenMarket_Calendar.csv",
)

# 2. Transactions (one file per year: 2024, 2025, 2026 + seeded garbage)
for yr in TARGET_YEARS:
    write_csv_and_upload(
        rows_gen=yield_transaction_rows(yr, TXNS_PER_YEAR, GARBAGE_TXNS_PER_YEAR),
        fieldnames=["transaction_date", "stock_date", "product_id", "customer_id", "store_id", "quantity"],
        relative_path=f"csv/transactions/MavenMarket_Transactions_{yr}.csv",
    )

# 3. Returns (2024-2026 + seeded garbage)
write_csv_and_upload(
    rows_gen=yield_return_rows(TARGET_YEARS, RETURNS_TOTAL, GARBAGE_RETURNS_COUNT),
    fieldnames=["return_date", "product_id", "store_id", "quantity"],
    relative_path="csv/returns/MavenMarket_Returns_2024-2026.csv",
)

# 4. Order Amendments (JSON Lines, 2024-2026 + seeded garbage)
write_jsonl_and_upload(
    lines_gen=yield_order_amendment_lines(TARGET_YEARS, NUM_AMENDMENTS, GARBAGE_AMENDMENTS),
    relative_path="json/order_amendments/order_amendments_01.json",
)

# 5. Promotions (2024-2026 active windows)
write_csv_and_upload(
    rows_gen=yield_promotion_rows(),
    fieldnames=[
        "promo_id", "promo_code", "promo_name", "promo_type",
        "discount_pct", "min_order_amount", "applicable_region",
        "start_date", "end_date", "is_active",
    ],
    relative_path="csv/promotions/MavenMarket_Promotions.csv",
)

# 6. Products Family Map
write_csv_and_upload(
    rows_gen=yield_product_family_rows(product_ids),
    fieldnames=[
        "product_id", "product_family", "product_department",
        "product_category", "product_subcategory", "is_perishable", "effective_date",
    ],
    relative_path="csv/products_family_map/products_family_map.csv",
)

# COMMAND ----------

# ==============================================================================
# Cell 5: Verify Landed ADLS Files & Preview Seeded Garbage Rows
# ==============================================================================
for subpath in [
    "csv/calendar",
    "csv/transactions",
    "csv/returns",
    "csv/promotions",
    "csv/products_family_map",
    "json/order_amendments",
]:
    print(f"=== synthetic/{subpath} ===")
    display(dbutils.fs.ls(f"{ABFSS_LANDING_SYNTHETIC}/{subpath}"))

df_txns = spark.read.option("header", "true").csv(f"{ABFSS_LANDING_SYNTHETIC}/csv/transactions/MavenMarket_Transactions_202*.csv")
df_rets = spark.read.option("header", "true").csv(f"{ABFSS_LANDING_SYNTHETIC}/csv/returns/MavenMarket_Returns_2024-2026.csv")
df_amd  = spark.read.option("columnNameOfCorruptRecord", "_corrupt_record").json(f"{ABFSS_LANDING_SYNTHETIC}/json/order_amendments/")

print(f"Transactions total rows (valid + garbage): {df_txns.count():,}")
print(f"Returns total rows      (valid + garbage): {df_rets.count():,}")
print(f"Amendments total rows   (valid + garbage): {df_amd.count():,}")

display(df_txns.filter(
    F.expr("try_to_date(transaction_date, 'M/d/yyyy')").isNull()
    | F.expr("try_to_date(stock_date, 'M/d/yyyy')").isNull()
    | (F.expr("try_to_date(stock_date, 'M/d/yyyy')") > F.expr("try_to_date(transaction_date, 'M/d/yyyy')"))
    | F.expr("try_cast(quantity AS INT)").isNull()
    | (F.expr("try_cast(quantity AS INT)") <= 0)
    | F.expr("try_cast(product_id AS INT)").isNull()
    | (F.expr("try_cast(product_id AS INT)") <= 0)
).limit(10))

display(df_rets.filter(
    F.expr("try_to_date(return_date, 'M/d/yyyy')").isNull()
    | F.expr("try_cast(quantity AS INT)").isNull()
    | (F.expr("try_cast(quantity AS INT)") <= 0)
    | F.expr("try_cast(product_id AS INT)").isNull()
    | (F.expr("try_cast(product_id AS INT)") <= 0)
).limit(10))

# COMMAND ----------


