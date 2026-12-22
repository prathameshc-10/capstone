import delta_sharing

# Path to the downloaded credential file (kept outside Git)
PROFILE_FILE = "config.share"

client = delta_sharing.SharingClient(PROFILE_FILE)

# 1. List all tables exposed to this recipient
print("Shared tables accessible to recipient:")
for tbl in client.list_all_tables():
    print(f"  - {tbl.share}.{tbl.schema}.{tbl.name}")

# 2. Load a shared Gold table directly into Pandas (zero data copy, no Spark cluster)
table_url = f"{PROFILE_FILE}#maven_market_gold_share.retail_analytics.dim_store"
df_stores = delta_sharing.load_as_pandas(table_url, limit=10)
print("\nSample rows from dim_store:")
print(df_stores.head())