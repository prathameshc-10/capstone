# Databricks notebook source
# ==============================================================================
# Cell 1: Widgets, Environment Targets & 2022-2023 Mapping Window
# ==============================================================================
import csv
import io
from datetime import date, datetime, timedelta

dbutils.widgets.dropdown("env", "all", ["all", "dev", "test", "prod"], "Target Environment")
dbutils.widgets.text("storage_account", "adlscap1", "ADLS Storage Account")
dbutils.widgets.text("container", "capstone", "ADLS Container")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"], "Dry Run (Preview Only)")

ENV_PARAM       = dbutils.widgets.get("env").strip().lower()
STORAGE_ACCOUNT = dbutils.widgets.get("storage_account").strip()
CONTAINER       = dbutils.widgets.get("container").strip()
DRY_RUN         = dbutils.widgets.get("dry_run").strip().lower() == "true"

TARGET_ENVS = ["dev", "test", "prod"] if ENV_PARAM == "all" else [ENV_PARAM]
assert set(TARGET_ENVS).issubset({"dev", "test", "prod"}), f"Invalid env: {ENV_PARAM}"

FILE_NAME = "MavenMarket_Stores.csv"
ROOT      = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net"

# Strictly before 2024-01-01 so every store opens/remodels prior to 2024-2026 transactions
TARGET_START = date(2022, 1, 1)
TARGET_END   = date(2023, 12, 31)
TARGET_SPAN  = (TARGET_END - TARGET_START).days

print(
    f"Configured -> ENVS={TARGET_ENVS} | Target Window={TARGET_START}..{TARGET_END} "
    f"| DRY_RUN={DRY_RUN}"
)

# COMMAND ----------

# ==============================================================================
# Cell 2: Date Parsing, Cleaning & Proportional Mapping Helpers
# ==============================================================================
def parse_store_date(value: str) -> date:
    val = (value or "").strip()
    for fmt in ("%m/%d/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(val, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"Unrecognized date format in {FILE_NAME}: '{val}'")


def format_mdy(d: date) -> str:
    """Preserves original M/D/YYYY format to match Silver parse_flexible_date."""
    return f"{d.month}/{d.day}/{d.year}"


def map_date_to_window(d: date, orig_min: date, orig_span: int) -> date:
    if orig_span <= 0:
        return TARGET_START
    ratio = (d - orig_min).days / orig_span
    mapped = TARGET_START + timedelta(days=int(round(ratio * TARGET_SPAN)))
    return max(TARGET_START, min(TARGET_END, mapped))


def decode_stores_csv(raw_bytes: bytes) -> str:
    try:
        text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw_bytes.decode("latin1")

    # Defensive guard in case a Drive-exported wrapper is ever encountered
    if not text.lstrip().startswith("store_id,") and "store_id," in text:
        idx = text.index("store_id,")
        text = text[idx:]
    return text

# COMMAND ----------

# ==============================================================================
# Cell 3: Read, Validate, Shift Dates to 2022-2023 & Write to ADLS
# ==============================================================================
preview_env = None
preview_rows = []

for env in TARGET_ENVS:
    target_path = f"{ROOT}/{env}/landing/raw/stores/{FILE_NAME}"
    print(f"\n=== Processing {env.upper()}: {target_path} ===")

    try:
        raw_bytes = spark.read.format("binaryFile").load(target_path).first()["content"]
    except Exception as exc:
        print(f"  [SKIPPED] Could not read {target_path}: {exc}")
        continue

    csv_text = decode_stores_csv(raw_bytes)
    reader = csv.DictReader(io.StringIO(csv_text))
    fieldnames = reader.fieldnames
    rows = list(reader)

    if not rows:
        print(f"  [SKIPPED] File is empty: {target_path}")
        continue

    parsed_opens   = [parse_store_date(r["first_opened_date"]) for r in rows]
    parsed_remodel = [parse_store_date(r["last_remodel_date"]) for r in rows]

    orig_min = min(parsed_opens)
    orig_max = max(parsed_remodel)

    # Idempotency guard: skip if all dates are already inside 2022-2023
    if orig_min >= TARGET_START and orig_max <= TARGET_END:
        print(
            f"  [SKIPPED - ALREADY SHIFTED] Dates are already within "
            f"{orig_min}..{orig_max}. No changes made."
        )
        continue

    orig_span = (orig_max - orig_min).days

    shifted_rows = []
    env_preview = []

    for r, old_open, old_rem in zip(rows, parsed_opens, parsed_remodel):
        new_open = map_date_to_window(old_open, orig_min, orig_span)
        new_rem  = map_date_to_window(old_rem,  orig_min, orig_span)

        assert TARGET_START <= new_open <= TARGET_END, f"Store {r['store_id']}: open {new_open} out of range"
        assert TARGET_START <= new_rem  <= TARGET_END, f"Store {r['store_id']}: remodel {new_rem} out of range"
        assert new_rem >= new_open, f"Store {r['store_id']}: remodel {new_rem} < open {new_open}"

        new_r = dict(r)
        new_r["first_opened_date"] = format_mdy(new_open)
        new_r["last_remodel_date"] = format_mdy(new_rem)
        shifted_rows.append(new_r)

        env_preview.append((
            int(r["store_id"]),
            str(r["store_name"]),
            str(r["first_opened_date"]),
            str(new_r["first_opened_date"]),
            str(r["last_remodel_date"]),
            str(new_r["last_remodel_date"]),
            int((new_rem - new_open).days),
        ))

    out_buf = io.StringIO()
    writer = csv.DictWriter(out_buf, fieldnames=fieldnames, lineterminator="\n")
    writer.writeheader()
    writer.writerows(shifted_rows)

    if DRY_RUN:
        print(f"  [DRY RUN] Would overwrite {len(shifted_rows)} rows at {target_path}")
    else:
        dbutils.fs.put(target_path, out_buf.getvalue(), overwrite=True)
        print(f"  [UPDATED] Overwrote {len(shifted_rows)} rows at {target_path}")

    if preview_env is None:
        preview_env = env
        preview_rows = env_preview

if preview_rows:
    print(f"\nPreview from {preview_env.upper()}:")
    display(
        spark.createDataFrame(
            preview_rows,
            [
                "store_id", "store_name",
                "old_first_opened", "new_first_opened",
                "old_last_remodel", "new_last_remodel",
                "new_remodel_gap_days",
            ],
        ).orderBy("store_id")
    )

if DRY_RUN:
    print("\nDRY RUN complete — no files were modified. Set dry_run = 'false' to apply changes.")

# COMMAND ----------


