# Databricks notebook source
# ==============================================================================
# Cell 1: Install confluent-kafka (Run once per cluster / isolate from state)
# ==============================================================================
# MAGIC %pip install confluent-kafka

# COMMAND ----------

# ==============================================================================
# Cell 2: Widgets, Landing Paths, Key Vault Secrets & Reference Keys
# ==============================================================================
from collections import deque
import json
import random
import threading
import time
import traceback
import uuid
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer
from pyspark.sql import functions as F

# 1. Environment, storage & run-mode widgets
dbutils.widgets.dropdown("env", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("storage_account", "adlscap1", "ADLS Storage Account")
dbutils.widgets.text("container", "capstone", "ADLS Container")
dbutils.widgets.text("secret_scope", "maven_cap", "Key Vault Secret Scope")
dbutils.widgets.dropdown("run_mode", "incremental_fresh", ["incremental_fresh", "initial_seed"], "Producer Mode")
dbutils.widgets.text("max_run_seconds", "300", "Auto-Stop Seconds (0 or blank = unlimited)")
dbutils.widgets.text("max_total_events", "", "Optional Max Events (blank = unlimited)")

ENV              = dbutils.widgets.get("env").strip().lower()
STORAGE_ACCOUNT  = dbutils.widgets.get("storage_account").strip()
CONTAINER        = dbutils.widgets.get("container").strip()
SECRET_SCOPE     = dbutils.widgets.get("secret_scope").strip()
RUN_MODE         = dbutils.widgets.get("run_mode").strip().lower()
MAX_RUN_RAW      = dbutils.widgets.get("max_run_seconds").strip()
MAX_EVENTS_RAW   = dbutils.widgets.get("max_total_events").strip()

assert ENV in {"dev", "test", "prod"}, f"Invalid env '{ENV}'. Must be dev, test, or prod."
assert RUN_MODE in {"incremental_fresh", "initial_seed"}, f"Invalid run_mode '{RUN_MODE}'."

MAX_RUN_SECONDS  = None if MAX_RUN_RAW in {"", "0", "none", "null"} else int(MAX_RUN_RAW)
MAX_TOTAL_EVENTS = None if MAX_EVENTS_RAW in {"", "0", "none", "null"} else int(MAX_EVENTS_RAW)
CATALOG_NAME     = f"maven_{ENV}"

# Landing paths matching capstone/{env}/landing/{raw,synthetic,mongodb}
ABFSS_LANDING           = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{ENV}/landing"
ABFSS_LANDING_RAW       = f"{ABFSS_LANDING}/raw"
ABFSS_LANDING_SYNTHETIC = f"{ABFSS_LANDING}/synthetic"
ABFSS_LANDING_MONGODB   = f"{ABFSS_LANDING}/mongodb"

# 2. Fetch Confluent Kafka credentials from Azure Key Vault-backed secret scope
KAFKA_BOOTSTRAP  = dbutils.secrets.get(scope=SECRET_SCOPE, key="bootstrap-servers-kafka")
KAFKA_API_KEY    = dbutils.secrets.get(scope=SECRET_SCOPE, key="api-key-kafka")
KAFKA_API_SECRET = dbutils.secrets.get(scope=SECRET_SCOPE, key="api-secret-kafka")

COUNTRY_CURRENCY = {"USA": "USD", "Canada": "CAD", "Mexico": "MXN"}
PAYMENT_METHODS  = ["CREDIT_CARD", "DEBIT_CARD", "APPLE_PAY", "PAYPAL", "UPI"]

# 3. Load reference keys from ADLS (raw + synthetic) & Bronze / landed MongoDB
stores = [
    {
        "store_id": int(r["store_id"]),
        "region_id": int(r["region_id"]),
        "region": str(r["store_country"]).strip(),
    }
    for r in spark.read.option("header", "true").option("inferSchema", "true")
             .csv(f"{ABFSS_LANDING_RAW}/stores/")
             .select("store_id", "region_id", "store_country")
             .dropna().collect()
]
store_by_id = {s["store_id"]: s for s in stores}

promos = [
    {"promo_code": str(r["promo_code"]), "region": str(r["applicable_region"])}
    for r in spark.read.option("header", "true").option("inferSchema", "true")
             .csv(f"{ABFSS_LANDING_SYNTHETIC}/csv/promotions/")
             .filter(F.col("is_active") == True)
             .select("promo_code", "applicable_region")
             .dropna().collect()
]

if spark.catalog.tableExists(f"{CATALOG_NAME}.bronze.brz_mongo_products"):
    prod_df = spark.table(f"{CATALOG_NAME}.bronze.brz_mongo_products")
else:
    prod_df = (
        spark.read
        .option("recursiveFileLookup", "true")
        .json(f"{ABFSS_LANDING_MONGODB}/products/")
    )

products = [
    {"product_id": int(r["product_id"]), "unit_price": round(float(r["product_retail_price"]), 2)}
    for r in prod_df.select(
        F.col("product_id").cast("int").alias("product_id"),
        F.col("product_retail_price").cast("double").alias("product_retail_price"),
    ).dropna().distinct().collect()
]

if spark.catalog.tableExists(f"{CATALOG_NAME}.bronze.brz_mongo_customers"):
    cust_df = spark.table(f"{CATALOG_NAME}.bronze.brz_mongo_customers")
else:
    cust_df = (
        spark.read
        .option("recursiveFileLookup", "true")
        .json(f"{ABFSS_LANDING_MONGODB}/customers/")
    )

customer_ids = [
    int(r["customer_id"])
    for r in cust_df.select(
        F.col("customer_id").cast("int").alias("customer_id")
    ).dropna().distinct().limit(1000).collect()
]

assert len(stores) > 0 and len(products) > 0 and len(customer_ids) > 0, (
    "Reference tables are empty! Ensure raw/stores, synthetic/csv/promotions, and MongoDB data exist."
)
print(
    f"Loaded -> Stores: {len(stores)}, Products: {len(products)}, "
    f"Customers: {len(customer_ids)}, Promos: {len(promos)} | Mode={RUN_MODE}"
)

# COMMAND ----------

# ==============================================================================
# Cell 3: Producer Config, Payload Builders & Quarantine/Edge-Case Generators
# ==============================================================================
MIN_DELAY_SEC      = 0.1
MAX_DELAY_SEC      = 0.5
ORDER_EVENT_PROB   = 0.65
GARBAGE_EVENT_PROB = 0.10  # M-30: Malformed/invalid payloads for Silver quarantine
DUPLICATE_PROB     = 0.05  # M-28: Re-emit exact duplicate event_id + event_time
LATE_EVENT_PROB    = 0.05  # A-32: 5m (in-window) or 15m (outside 10m watermark)

delivery_errors        = []
recent_valid_orders    = deque(maxlen=50)
recent_valid_inventory = deque(maxlen=50)


def delivery_report(err, msg):
    if err is not None:
        delivery_errors.append(f"{msg.topic()} key={msg.key()}: {err}")
        print(f"Delivery failed for {msg.topic()}: {err}")


stream_producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": KAFKA_API_KEY,
    "sasl.password": KAFKA_API_SECRET,
    "linger.ms": 0,
    "batch.num.messages": 1,
})

stop_event = threading.Event()
stream_stats = {
    "orders_valid": 0,
    "orders_duplicate": 0,
    "orders_late": 0,
    "orders_garbage": 0,
    "inventory_valid": 0,
    "inventory_duplicate": 0,
    "inventory_late": 0,
    "inventory_garbage": 0,
    "running": False,
    "thread_error": None,
}


def build_promo_groups(region: str, allow_null: bool = False, idx: int = 1):
    if allow_null and idx % 10 == 0:
        return None
    eligible = [p["promo_code"] for p in promos if p["region"] in ("ALL", region)]
    if len(eligible) >= 3:
        picks = random.sample(eligible, 3)
        return [[picks[0]], [picks[1], picks[2]]]
    return [eligible] if eligible else []


def build_order_payload(
    order_id: str,
    customer_id: int,
    store: dict,
    event_ts_iso: str,
    idx: int,
    items_mode: str = "normal",
    allow_null_promos: bool = False,
):
    if items_mode == "null":
        final_items, final_total = None, 0.0
    elif items_mode == "empty":
        final_items, final_total = [], 0.0
    else:
        sampled_prods = random.sample(products, k=min(random.randint(1, 3), len(products)))
        final_items = []
        order_total = 0.0
        for p in sampled_prods:
            qty = random.randint(1, 4)
            line_total = round(qty * p["unit_price"], 2)
            order_total += line_total
            final_items.append({
                "product_id": p["product_id"],
                "quantity": qty,
                "unit_price": p["unit_price"],
                "line_total": line_total,
            })
        final_total = round(order_total, 2)

    return {
        "event_id": f"EVT-ORD-{uuid.uuid4().hex[:10].upper()}",
        "event_type": "order_created",
        "order_id": order_id,
        "event_time": event_ts_iso,
        "customer": {"id": customer_id, "region": store["region"]},
        "store_id": store["store_id"],
        "region_id": store["region_id"],
        "items": final_items,
        "promotion_groups": build_promo_groups(store["region"], allow_null=allow_null_promos, idx=idx),
        "payment": {
            "method": random.choice(PAYMENT_METHODS),
            "currency": COUNTRY_CURRENCY.get(store["region"], "USD"),
        },
        "order_status": random.choices(["CONFIRMED", "SHIPPED", "CANCELLED"], weights=[75, 20, 5])[0],
        "order_total": final_total,
    }


def build_inventory_payload(store: dict, prod: dict, event_ts_iso: str) -> dict:
    event_type = random.choice(["RESTOCK", "SALE_DEDUCTION", "DAMAGED_WRITEOFF", "AUDIT_ADJUSTMENT"])
    qty_delta = random.randint(10, 100) if event_type == "RESTOCK" else -random.randint(1, 15)
    return {
        "event_id": f"EVT-INV-{uuid.uuid4().hex[:10].upper()}",
        "event_type": event_type,
        "event_time": event_ts_iso,
        "store_id": store["store_id"],
        "region_id": store["region_id"],
        "region": store["region"],
        "product_id": prod["product_id"],
        "quantity_delta": qty_delta,
        "warehouse_code": f"WH-{store['region'][:3].upper()}-{random.randint(1, 3)}",
    }


def build_garbage_order(now_iso: str):
    bad_id = f"ORD-BAD-{uuid.uuid4().hex[:6].upper()}"
    evt_id = f"EVT-BAD-{uuid.uuid4().hex[:8].upper()}"
    mode = random.choice([
        "truncated_json",
        "non_json_text",
        "null_primary_keys",
        "type_mismatch",
        "invalid_business_rules",
    ])

    if mode == "truncated_json":
        return bad_id, f'{{"event_id": "{evt_id}", "order_id": "{bad_id}", "order_total": 99.5'
    if mode == "non_json_text":
        return bad_id, f"CORRUPT_ORDER_STREAM_BYTES::{evt_id}::NOT_JSON"
    if mode == "null_primary_keys":
        return bad_id, json.dumps({
            "event_id": None,
            "event_type": "order_created",
            "order_id": None,
            "event_time": now_iso,
            "customer": {"id": None, "region": "UNKNOWN"},
            "store_id": None,
            "items": [],
            "order_total": 0.0,
        })
    if mode == "type_mismatch":
        return bad_id, json.dumps({
            "event_id": evt_id,
            "event_type": "order_created",
            "order_id": bad_id,
            "event_time": "NOT_A_VALID_TIMESTAMP",
            "customer": {"id": "CUST_STRING_ERR", "region": "USA"},
            "store_id": "INVALID_STORE_INT",
            "region_id": "NAN",
            "items": "SHOULD_BE_ARRAY",
            "order_status": "CONFIRMED",
            "order_total": "FREE_MONEY",
        })
    return bad_id, json.dumps({
        "event_id": evt_id,
        "event_type": "order_created",
        "order_id": bad_id,
        "event_time": now_iso,
        "customer": {"id": -999, "region": "MARS"},
        "store_id": -1,
        "region_id": -1,
        "items": [{"product_id": -5, "quantity": -10, "unit_price": -49.99, "line_total": -499.90}],
        "promotion_groups": [],
        "payment": {"method": "BARTER", "currency": "ZZZ"},
        "order_status": "CORRUPTED_STATUS",
        "order_total": -499.90,
    })


def build_garbage_inventory(now_iso: str):
    bad_key = f"INV-BAD-{uuid.uuid4().hex[:6].upper()}"
    evt_id = f"EVT-INV-BAD-{uuid.uuid4().hex[:8].upper()}"
    mode = random.choice([
        "truncated_json",
        "non_json_text",
        "null_keys",
        "type_mismatch",
        "invalid_event_type",
    ])

    if mode == "truncated_json":
        return bad_key, f'{{"event_id": "{evt_id}", "product_id": 101, "quantity_delta": '
    if mode == "non_json_text":
        return bad_key, f"GARBAGE_INVENTORY_PAYLOAD::{evt_id}"
    if mode == "null_keys":
        return bad_key, json.dumps({
            "event_id": evt_id,
            "event_type": "RESTOCK",
            "event_time": None,
            "store_id": None,
            "product_id": None,
            "quantity_delta": None,
        })
    if mode == "type_mismatch":
        return bad_key, json.dumps({
            "event_id": evt_id,
            "event_type": "RESTOCK",
            "event_time": "2026-99-99T99:99:99Z",
            "store_id": "STORE_ABC",
            "product_id": "PROD_XYZ",
            "quantity_delta": "FIFTY_UNITS",
        })
    return bad_key, json.dumps({
        "event_id": evt_id,
        "event_type": "UNKNOWN_MOVEMENT",
        "event_time": now_iso,
        "store_id": -99,
        "region_id": -1,
        "region": "INVALID_REGION",
        "product_id": -1,
        "quantity_delta": 0,
        "warehouse_code": "",
    })


def safe_produce(topic: str, key: str, value: str):
    while not stop_event.is_set():
        try:
            stream_producer.produce(topic=topic, key=key, value=value, callback=delivery_report)
            stream_producer.poll(0)
            return
        except BufferError:
            stream_producer.poll(0.5)


def seed_amendment_synced_orders(limit: int = 50):
    """Optional one-time seed in initial_seed mode to emit orders matching order_amendments."""
    try:
        amendments = (
            spark.read.option("recursiveFileLookup", "true")
            .json(f"{ABFSS_LANDING_SYNTHETIC}/json/order_amendments/")
            .filter(
                F.col("amendment_id").isNotNull()
                & F.col("order_id").isNotNull()
                & F.col("customer_id").isNotNull()
                & F.col("store_id").isNotNull()
                & F.col("event_timestamp").isNotNull()
            )
            .select("order_id", "customer_id", "store_id", "event_timestamp")
            .limit(limit)
            .collect()
        )
    except Exception as exc:
        print(f"[Info] Skipping amendment-synced seed ({type(exc).__name__}: {exc})")
        return

    seeded = 0
    for idx, amd in enumerate(amendments, start=1):
        try:
            amd_dt = datetime.fromisoformat(str(amd["event_timestamp"]).replace("Z", "+00:00"))
        except Exception:
            amd_dt = datetime.now(timezone.utc)
        order_dt = (amd_dt - timedelta(minutes=10)).isoformat()
        store = store_by_id.get(int(amd["store_id"]), random.choice(stores))
        payload = build_order_payload(
            order_id=str(amd["order_id"]),
            customer_id=int(amd["customer_id"]),
            store=store,
            event_ts_iso=order_dt,
            idx=idx,
            items_mode="normal",
            allow_null_promos=False,
        )
        serialized = json.dumps(payload)
        safe_produce("online_orders", payload["order_id"], serialized)
        if payload["items"]:
            recent_valid_orders.append((payload["order_id"], serialized))
        seeded += 1

    stream_producer.flush(timeout=15)
    print(f"Seeded {seeded} amendment-synced orders to online_orders.")

# COMMAND ----------

# ==============================================================================
# Cell 4: Start Non-Blocking Background Kafka Producer Thread
# ==============================================================================
def continuous_event_stream():
    delivery_errors.clear()
    recent_valid_orders.clear()
    recent_valid_inventory.clear()
    stream_stats["running"] = True
    stream_stats["thread_error"] = None
    order_idx = 0

    try:
        if RUN_MODE == "initial_seed":
            seed_amendment_synced_orders(limit=50)

        while not stop_event.is_set():
            now_utc = datetime.now(timezone.utc)
            now_iso = now_utc.isoformat()
            is_order = random.random() < ORDER_EVENT_PROB
            bucket = random.random()

            if is_order:
                if bucket < GARBAGE_EVENT_PROB:
                    key, raw_val = build_garbage_order(now_iso)
                    safe_produce("online_orders", key, raw_val)
                    stream_stats["orders_garbage"] += 1
                elif bucket < (GARBAGE_EVENT_PROB + DUPLICATE_PROB) and recent_valid_orders:
                    dup_key, dup_val = random.choice(recent_valid_orders)
                    safe_produce("online_orders", dup_key, dup_val)
                    stream_stats["orders_duplicate"] += 1
                else:
                    order_idx += 1
                    store = random.choice(stores)
                    is_late = bucket < (GARBAGE_EVENT_PROB + DUPLICATE_PROB + LATE_EVENT_PROB)
                    if is_late:
                        late_mins = random.choice([5, 15])
                        event_ts_iso = (now_utc - timedelta(minutes=late_mins)).isoformat()
                    else:
                        event_ts_iso = now_iso

                    payload = build_order_payload(
                        order_id=f"ORD-{uuid.uuid4().hex[:8].upper()}",
                        customer_id=random.choice(customer_ids),
                        store=store,
                        event_ts_iso=event_ts_iso,
                        idx=order_idx,
                        items_mode="null" if order_idx % 200 == 0 else "normal",
                        allow_null_promos=True,
                    )
                    serialized = json.dumps(payload)
                    safe_produce("online_orders", payload["order_id"], serialized)

                    if is_late:
                        stream_stats["orders_late"] += 1
                    else:
                        stream_stats["orders_valid"] += 1
                        if payload["items"]:
                            recent_valid_orders.append((payload["order_id"], serialized))
            else:
                if bucket < GARBAGE_EVENT_PROB:
                    key, raw_val = build_garbage_inventory(now_iso)
                    safe_produce("inventory_events", key, raw_val)
                    stream_stats["inventory_garbage"] += 1
                elif bucket < (GARBAGE_EVENT_PROB + DUPLICATE_PROB) and recent_valid_inventory:
                    dup_key, dup_val = random.choice(recent_valid_inventory)
                    safe_produce("inventory_events", dup_key, dup_val)
                    stream_stats["inventory_duplicate"] += 1
                else:
                    store = random.choice(stores)
                    prod = random.choice(products)
                    is_late = bucket < (GARBAGE_EVENT_PROB + DUPLICATE_PROB + LATE_EVENT_PROB)
                    if is_late:
                        late_mins = random.choice([5, 15])
                        event_ts_iso = (now_utc - timedelta(minutes=late_mins)).isoformat()
                    else:
                        event_ts_iso = now_iso

                    inv_payload = build_inventory_payload(store, prod, event_ts_iso)
                    serialized = json.dumps(inv_payload)
                    safe_produce("inventory_events", str(prod["product_id"]), serialized)

                    if is_late:
                        stream_stats["inventory_late"] += 1
                    else:
                        stream_stats["inventory_valid"] += 1
                        recent_valid_inventory.append((str(prod["product_id"]), serialized))

            delay = random.uniform(MIN_DELAY_SEC, MAX_DELAY_SEC)
            if delay > 0:
                stop_event.wait(timeout=delay)
    except Exception:
        stream_stats["thread_error"] = traceback.format_exc()
    finally:
        undelivered = stream_producer.flush(timeout=30)
        stream_stats["running"] = False
        print(f"Stream stopped. Undelivered: {undelivered} | Delivery errors: {len(delivery_errors)}")


if "kafka_thread" in globals() and kafka_thread.is_alive():
    stop_event.set()
    kafka_thread.join(timeout=10)

stop_event.clear()
stream_stats.update({
    "orders_valid": 0,
    "orders_duplicate": 0,
    "orders_late": 0,
    "orders_garbage": 0,
    "inventory_valid": 0,
    "inventory_duplicate": 0,
    "inventory_late": 0,
    "inventory_garbage": 0,
    "thread_error": None,
})

kafka_thread = threading.Thread(target=continuous_event_stream, daemon=True)
kafka_thread.start()
print(
    f"Continuous Kafka producer started (mode={RUN_MODE}, "
    f"garbage={int(GARBAGE_EVENT_PROB * 100)}%, "
    f"duplicate={int(DUPLICATE_PROB * 100)}%, "
    f"late={int(LATE_EVENT_PROB * 100)}%)."
)

# COMMAND ----------

# ==============================================================================
# Cell 5: Live Stream Monitor & Auto-Stop Timer (Run individually)
# ==============================================================================
POLL_INTERVAL = 5
start_ts = time.time()

try:
    while kafka_thread.is_alive():
        elapsed = time.time() - start_ts
        total_orders = (
            stream_stats["orders_valid"]
            + stream_stats["orders_duplicate"]
            + stream_stats["orders_late"]
            + stream_stats["orders_garbage"]
        )
        total_inv = (
            stream_stats["inventory_valid"]
            + stream_stats["inventory_duplicate"]
            + stream_stats["inventory_late"]
            + stream_stats["inventory_garbage"]
        )
        total_sent = total_orders + total_inv

        print(
            f"[{int(elapsed):>4}s] Total: {total_sent} | "
            f"Orders (valid={stream_stats['orders_valid']}, dup={stream_stats['orders_duplicate']}, "
            f"late={stream_stats['orders_late']}, garbage={stream_stats['orders_garbage']}) | "
            f"Inventory (valid={stream_stats['inventory_valid']}, dup={stream_stats['inventory_duplicate']}, "
            f"late={stream_stats['inventory_late']}, garbage={stream_stats['inventory_garbage']}) | "
            f"Errors: {len(delivery_errors)}"
        )

        if MAX_RUN_SECONDS is not None and elapsed >= MAX_RUN_SECONDS:
            print(f"Reached MAX_RUN_SECONDS ({MAX_RUN_SECONDS}s). Stopping stream...")
            break
        if MAX_TOTAL_EVENTS is not None and total_sent >= MAX_TOTAL_EVENTS:
            print(f"Reached MAX_TOTAL_EVENTS ({MAX_TOTAL_EVENTS}). Stopping stream...")
            break

        time.sleep(POLL_INTERVAL)

except KeyboardInterrupt:
    print("Cancel detected. Stopping stream...")

finally:
    stop_event.set()
    kafka_thread.join(timeout=35)
    if stream_stats["thread_error"]:
        print("=== Background Thread Error ===\n" + stream_stats["thread_error"])
    print(
        f"=== Stream Shutdown Complete ===\n"
        f"online_orders    -> valid: {stream_stats['orders_valid']}, dup: {stream_stats['orders_duplicate']}, "
        f"late: {stream_stats['orders_late']}, garbage: {stream_stats['orders_garbage']}\n"
        f"inventory_events -> valid: {stream_stats['inventory_valid']}, dup: {stream_stats['inventory_duplicate']}, "
        f"late: {stream_stats['inventory_late']}, garbage: {stream_stats['inventory_garbage']}\n"
        f"delivery_errors  -> {len(delivery_errors)}"
    )

# COMMAND ----------

# ==============================================================================
# Cell 6: Manual Stop / Status Check (Run individually)
# ==============================================================================
if "stop_event" in globals() and "kafka_thread" in globals():
    if kafka_thread.is_alive():
        print("Stopping continuous Kafka stream...")
        stop_event.set()
        kafka_thread.join(timeout=35)
    else:
        print("Kafka stream is already stopped.")

    if stream_stats.get("thread_error"):
        print("=== Background Thread Error ===\n" + stream_stats["thread_error"])

    print(
        f"=== Stream Status / Shutdown ===\n"
        f"Thread still alive : {kafka_thread.is_alive()}\n"
        f"online_orders      -> valid: {stream_stats['orders_valid']}, dup: {stream_stats['orders_duplicate']}, "
        f"late: {stream_stats['orders_late']}, garbage: {stream_stats['orders_garbage']}\n"
        f"inventory_events   -> valid: {stream_stats['inventory_valid']}, dup: {stream_stats['inventory_duplicate']}, "
        f"late: {stream_stats['inventory_late']}, garbage: {stream_stats['inventory_garbage']}\n"
        f"delivery_errors    -> {len(delivery_errors)}"
    )
else:
    print("No active stream found in this notebook session.")