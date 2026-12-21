# Databricks notebook source
# Databricks notebook source
# ==============================================================================
# MULTI-ENVIRONMENT UNITY CATALOG SCHEMA & MANAGED STORAGE SETUP
# Aligns maven_{env}.{layer} -> abfss://capstone@adlscap.dfs.core.windows.net/{env}/{layer}/
# ==============================================================================
dbutils.widgets.dropdown("env", "all", ["all", "dev", "test", "prod"], "Target Environment")
dbutils.widgets.text("storage_account", "adlscap", "ADLS Storage Account")
dbutils.widgets.text("container", "capstone", "ADLS Container")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"], "Dry Run (Inspect Only)")
dbutils.widgets.dropdown(
    "drop_misaligned",
    "true",
    ["true", "false"],
    "Drop & Recreate Misaligned Schemas",
)

ENV_PARAM       = dbutils.widgets.get("env").strip().lower()
STORAGE_ACCOUNT = dbutils.widgets.get("storage_account").strip()
CONTAINER       = dbutils.widgets.get("container").strip()
DRY_RUN         = dbutils.widgets.get("dry_run").strip().lower() == "true"
DROP_MISALIGNED = dbutils.widgets.get("drop_misaligned").strip().lower() == "true"

TARGET_ENVS = ["dev", "test", "prod"] if ENV_PARAM == "all" else [ENV_PARAM]
ROOT_ABFSS  = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net"

LAYER_DESCRIPTIONS = {
    "bronze":     "Append-only raw Delta tables with ingestion audit metadata",
    "silver":     "Cleansed, deduplicated, flattened, and SCD Type 2 tables",
    "gold":       "Governed dimensional star schema and aggregated materialized views",
    "operations": "Quarantine records, DQ rule logs, reconciliation, and platform telemetry",
}


def get_schema_storage_root(catalog: str, schema: str):
    """
    Returns:
      - None if the catalog or schema does not exist yet
      - The explicit Storage Root / Location string (without trailing slash) if set
      - "" if the schema exists without an explicit schema-level Storage Root
    """
    try:
        desc_df = spark.sql(f"DESCRIBE SCHEMA EXTENDED `{catalog}`.`{schema}`")
        for row in desc_df.collect():
            # Column names vary across DBR versions (database_description_item vs info_name)
            prop  = str(row[0] or "").strip()
            value = str(row[1] or "").strip()
            if prop in ("Storage Root", "Location", "Root Location"):
                return value.rstrip("/")
        return ""  # Schema exists, but inherits catalog/metastore root
    except Exception:
        return None  # Catalog or schema does not exist


summary_rows = []

for env in TARGET_ENVS:
    catalog = f"maven_{env}"
    catalog_root = f"{ROOT_ABFSS}/{env}/"

    print(f"\n{'=' * 75}\nEnvironment: {env.upper()} | Catalog: {catalog}\n{'=' * 75}")

    # Ensure the environment catalog exists (uses {env}/ as catalog-level default managed root)
    if DRY_RUN:
        print(f"[DRY RUN] Ensure catalog `{catalog}` exists (MANAGED LOCATION '{catalog_root}')")
    else:
        spark.sql(f"""
            CREATE CATALOG IF NOT EXISTS `{catalog}`
            MANAGED LOCATION '{catalog_root}'
            COMMENT 'Maven Market {env.upper()} environment catalog'
        """)

    for layer, desc in LAYER_DESCRIPTIONS.items():
        expected_loc = f"{ROOT_ABFSS}/{env}/{layer}"
        current_loc  = get_schema_storage_root(catalog, layer)

        if current_loc == expected_loc:
            status = "OK (Already Aligned)"
            print(f"  [OK] `{catalog}`.`{layer}` -> {current_loc}/")

        elif current_loc is None:
            if DRY_RUN:
                status = "DRY_RUN: Would Create"
                print(f"  [DRY RUN] Would CREATE `{catalog}`.`{layer}` -> {expected_loc}/")
            else:
                spark.sql(f"""
                    CREATE SCHEMA `{catalog}`.`{layer}`
                    MANAGED LOCATION '{expected_loc}/'
                    COMMENT 'Maven Market {layer.capitalize()} Layer ({env}) - {desc}'
                """)
                status = "CREATED"
                print(f"  [CREATED] `{catalog}`.`{layer}` -> {expected_loc}/")

        else:
            # Schema exists, but points to the wrong ADLS folder (e.g., root bronze/dev/)
            print(
                f"  [MISALIGNED] `{catalog}`.`{layer}`\n"
                f"      Current : {current_loc}/\n"
                f"      Expected: {expected_loc}/"
            )
            if DRY_RUN:
                status = "DRY_RUN: Would Drop & Recreate"
            elif DROP_MISALIGNED:
                spark.sql(f"DROP SCHEMA IF EXISTS `{catalog}`.`{layer}` CASCADE")
                spark.sql(f"""
                    CREATE SCHEMA `{catalog}`.`{layer}`
                    MANAGED LOCATION '{expected_loc}/'
                    COMMENT 'Maven Market {layer.capitalize()} Layer ({env}) - {desc}'
                """)
                status = "RECREATED (Fixed Location)"
                print(f"  [RECREATED] `{catalog}`.`{layer}` -> {expected_loc}/")
            else:
                status = "SKIPPED (Misaligned)"

        final_loc = get_schema_storage_root(catalog, layer) if not DRY_RUN else current_loc
        summary_rows.append((env, f"{catalog}.{layer}", current_loc or "(missing)", f"{expected_loc}/", status, final_loc or "(pending)"))

display(
    spark.createDataFrame(
        summary_rows,
        ["env", "full_schema", "previous_storage_root", "target_storage_root", "action", "verified_storage_root"],
    )
)

# COMMAND ----------

