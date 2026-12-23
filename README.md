# Maven Market Lakehouse
 
An end-to-end retail data platform on **Azure Databricks**. It ingests batch and streaming data, refines it through a Bronze → Silver → Gold (medallion) architecture, and serves it through semantic views and dashboards, with governance, monitoring and CI/CD built in.
 
## Architecture
 
```mermaid
flowchart LR
    A[CSV / JSON files on ADLS Gen2] --> B
    M[MongoDB Atlas<br/>customers, products] --> L[ADLS landing zone]
    K[Confluent Kafka<br/>online orders, inventory] --> L
    L --> B[Bronze<br/>raw]
    B --> S[Silver<br/>cleaned, deduplicated]
    S --> G[Gold<br/>star schema]
    S --> Q[Quarantine tables]
    G --> V[Semantic views]
    V --> D[Dashboards]
```
 
## Highlights
 
- **Batch and streaming pipelines** built with Lakeflow Declarative Pipelines and Auto Loader.
- **Change history:** customers are tracked as SCD Type 2, products as SCD Type 1.
- **Data quality:** pipeline expectations, with bad records routed to quarantine tables.
- **Dimensional model:** dimensions for customer, product, store, region, calendar and promotion; facts for sales, returns, order amendments and online orders.
- **Governance:** Unity Catalog, row-level security by sales region, masking of PII and financial columns, Delta Sharing and lineage checks.
- **Operations:** reconciliation checks, telemetry collection, SLA breach logging, smoke tests and SQL alerts.
- **Deployment:** Databricks Asset Bundles with `dev`, `test` and `prod` targets, automated through GitHub Actions.
 
## Tech Stack
 
Azure Databricks, PySpark, SQL, Delta Lake, Unity Catalog, ADLS Gen2, Azure Key Vault, MongoDB Atlas, Confluent Kafka, pytest, GitHub Actions.
 
## Project Structure
 
```
├── .github/workflows/      CI/CD pipeline
├── resources/              Jobs, pipelines, schemas, alerts, dashboards (YAML)
├── src/
│   ├── seed_scripts/       Synthetic data, MongoDB seeding, Kafka producer
│   ├── ingestion/          MongoDB and Kafka to ADLS
│   ├── pipelines/          Batch and streaming medallion pipelines
│   ├── Semantic/           Business-friendly views over Gold
│   ├── Innovation/         Regional revenue anomaly detection
│   ├── governance/         Grants, security, masking, sharing, lineage
│   ├── operations/         Reconciliation, telemetry, recovery, runbook
│   ├── dashboards/         Dashboard definitions
│   └── helpers/            Shared transformation logic
├── tests/unit_test/        PySpark unit tests
└── databricks.yml          Bundle configuration
```
 
## Getting Started
 
### Prerequisites
 
- An Azure Databricks workspace with Unity Catalog
- An ADLS Gen2 account set up as a Unity Catalog external location
- MongoDB Atlas and Confluent Kafka clusters
- Databricks CLI, Python 3.12 and Java 17
 
### 1. Configure
 
In `databricks.yml`, set the workspace `host`, `storage_account`, `container`, `warehouse_id`, `alert_email`, `alert_email_2` and `sp_app_id` to your own values. Update the host in `.github/workflows/ci_cd.yml` too.
 
Create a secret scope named `maven_cap` containing:
 
| Secret key | Value |
|---|---|
| `mongodb-atlas-uri` | MongoDB connection string |
| `bootstrap-servers-kafka` | Kafka bootstrap servers |
| `api-key-kafka` | Kafka API key |
| `api-secret-kafka` | Kafka API secret |
 
### 2. Run the tests locally
 
```bash
pip install -r requirements-dev.txt   # installs pytest and PySpark
pytest                                # runs the tests in tests/unit_test
```
 
### 3. Deploy
 
```bash
databricks bundle validate -t dev     # checks the configuration for errors
databricks bundle deploy -t dev       # creates the jobs, pipelines and schemas
```
 
### 4. Load data and run
 
Place the stores and regions CSV files in the raw landing folder, then run these notebooks from `src/seed_scripts/` in Databricks:
 
1. `generate_synthetic_data.py`
2. `seed_mongodb.py`
3. `kafka_producer.py`
 
Then start the full workflow:
 
```bash
databricks bundle run job_maven_master_orchestrator -t dev   # ingest, transform, verify
```
 
## CI/CD
 
| Trigger | What happens |
|---|---|
| Pull request to `dev` or `main` | Unit tests and bundle validation |
| Push to `main` | Deploy to `test`, run the workflow and smoke tests, then deploy to `prod` |
| Manual run | Deploy to the chosen target (`test` or `prod`) |
 
The workflow needs the `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` GitHub secrets.
 
## Documentation
 
- [Production runbook](src/operations/production_runbook.md)
- [SLAs, SLOs and recovery plan](src/operations/sla_slo_and_recovery.md)
- [Well-Architected review and known limitations](src/operations/well_architected_review.md)
 