# Maven Market Lakehouse — Operational SLAs/SLOs & RPO/RTO Recovery Plan

**Scope:** `maven_dev`, `maven_test`, `maven_prod` | **Storage:** `abfss://capstone@adlscap1.dfs.core.windows.net/{env}/`  
**Owner:** Data Platform Engineering (`sp-maven-cicd-deployer` for `test`/`prod` execution)

---

## 1. Operational SLAs & SLOs (M-120)

| Operational Domain | SLI (Measured Metric) | Internal SLO Target | External SLA Commitment | Measurement Source & Alerting |
| :--- | :--- | :--- | :--- | :--- |
| **Batch Availability** | % of scheduled daily `job_maven_master_orchestrator` runs completing end-to-end before 07:00 UTC | 99.5% monthly success; end-to-end duration ≤ 30 min (`prod`: `sla_duration_sec=1800`, `test`: `2400`, `dev`: `3600`) | 99.0% monthly; Gold tables available by 08:00 UTC | `operations.ops_job_runs`, `operations.ops_pipeline_runs`, native job failure + duration warning emails |
| **Streaming Latency** | End-to-end lag (`processing_time - event_time`) for `online_orders` and `inventory_events` in continuous/active mode | p95 ≤ 5 min; max freshness lag ≤ 15 min (`ops_data_freshness` streaming threshold) | ≤ 15 min during active streaming windows; 10-min watermark tolerance for late events | `operations.ops_streaming_health`, `operations.ops_data_freshness`, `alert_data_freshness_breach` |
| **Dashboard Freshness** | Age of latest committed Delta version in Gold fact/summary tables feeding AI/BI Dashboards | Batch Gold tables ≤ 24 hours (1,440 min); Streaming Gold tables ≤ 15 min (when active) | Batch ≤ 24 hours; Streaming ≤ 30 min | `operations.ops_data_freshness` (`slo_status = 'HEALTHY'`), `alert_data_freshness_breach` |
| **Critical Query Response** | p95 execution latency on Serverless SQL Warehouse (`d6422e6918d040fd`) for Gold executive KPIs & RLS-filtered regional queries | p95 ≤ 3 seconds (warm warehouse); cold-start + query ≤ 15 seconds | p95 ≤ 5 seconds (warm) | `system.query.history` filtered by warehouse ID `d6422e6918d040fd` |
| **Data Quality (DQ)** | Lakeflow expectation pass rate (`passed_records / total_records`) and source-to-Gold reconciliation variance | Pass rate ≥ 99.0%; Quarantine rate ≤ 1.0%; Financial variance ≤ $0.05; Explode line-vs-header variance < $0.01; 0 orphan FKs | Pass rate ≥ 98.0% excluding intentionally seeded/malformed external payloads; 0 unlogged drops | `operations.ops_dq_rule_results`, `operations.ops_reconciliation`, `operations.ops_quarantine_summary`, `alert_quarantine_rate_spike` |
| **Recovery & Incident Response** | Time to detect breach, triage root cause, and restore clean Gold state | Detection ≤ 15 min (automated alert); Recovery ≤ 60 min (Gold Delta `RESTORE` or batch replay) | Detection ≤ 30 min; Critical data recovery ≤ 4 hours | `operations.ops_job_runs`, `operations.ops_quarantine_records`, Delta `DESCRIBE HISTORY` |

### Error Budget & Escalation Policy
* **Batch Error Budget (99.5% monthly):** Maximum 1 failed scheduled daily run per 6 months without corrective engineering review.
* **DQ Circuit Breaker:** `src/operations/reconciliation` runs with `fail_on_error=true` in `test`/`prod`. Any `FAIL` on row conservation, financial parity, or pre/post-explode checks halts downstream promotion and triggers incident logging.

---

## 2. RPO/RTO Expectations & Component Recovery Strategy (M-122)

| Platform Component | Target RPO (Max Data Loss) | Target RTO (Max Recovery Time) | Primary Failure Modes | Recovery Mechanism & Procedure |
| :--- | :--- | :--- | :--- | :--- |
| **ADLS Gen2 Landing Zone (`adlscap1/capstone/{env}/landing`)** | 0 min (for landed immutable files; Azure LRS/ZRS durable storage) | 15–30 min | Accidental file deletion, malformed batch drop, storage permission drift | Raw reference files (`raw/stores/`, `raw/regions/`) are read-only and restorable from source backups/Git. Synthetic and MongoDB extracts are regenerated/re-extracted idempotently. Enable ADLS soft delete (7–14 days) for production recovery. |
| **Unity Catalog Managed Delta Tables (`bronze`, `silver`, `gold`, `operations`)** | 0 min (last committed ACID Delta version) | 5–15 min (table restore) / 30–45 min (full rebuild) | Bad transformation deploy, accidental `DELETE`/`UPDATE`, schema corruption | 1. **Point-in-time recovery:** Inspect `DESCRIBE HISTORY <tbl>` and execute `RESTORE TABLE <tbl> TO VERSION AS OF <v>` (within Delta log/VACUUM retention window, ≥ 7 days).<br>2. **Full rebuild:** Re-run `ldp_maven_batch_medallion` (`Full refresh`) from append-only ADLS landing files and Bronze history. |
| **Confluent Kafka (`online_orders`, `inventory_events`) & Checkpoints** | 0 min (within Kafka topic retention window, default 7 days) | 15–30 min | Consumer crash, checkpoint corruption, transient broker auth/network failure | `land_kafka_to_adls` and Auto Loader persist offsets/checkpoints under `{env}/landing/_meta/checkpoints/`. On transient crash, restart `job_maven_streaming_runner` to resume exactly-once from last committed offset. On corrupted checkpoint, reset checkpoint to last committed `kafka_offset` in `brz_kafka_*` and replay; Silver deduplication (`event_id` + 10-min watermark) prevents duplicates. |
| **MongoDB Atlas (`customers`, `products`)** | Last incremental watermark (≤ 24 hours; 0 min via Atlas snapshots) | 20–30 min | Atlas connectivity timeout, credential expiry, bad upstream update | `src/ingestion/mongodb_ingest` extracts incrementally via `updated_at` watermark and lands immutable JSON snapshots to `{env}/landing/mongodb/`. For bad upstream updates, `silver_customers_scd2` (`AUTO CDC` SCD Type 2) preserves historical `__START_AT`/`__END_AT` windows; rewind watermark or restore from Atlas continuous backup. |
| **Lakeflow Jobs, Pipelines, Dashboards & Alerts (Control Plane)** | 0 min (100% declarative Infrastructure as Code in Git) | 10–15 min | Accidental UI edit/deletion, misconfigured task, broken release | All definitions live in `databricks.yml` and `resources/*.yml`. Roll back by reverting the Git commit on `main` (or running `workflow_dispatch` on a known-good tag) so GitHub Actions executes `databricks bundle deploy -t <env>` via `sp-maven-cicd-deployer`. |
| **Azure Key Vault & Databricks Secret Scope (`maven_cap`)** | 0 min (Key Vault soft-delete + purge protection) | 10–20 min | Expired OAuth secret, rotated Kafka/MongoDB API key | Rotate key in Confluent/Atlas/Databricks Service Principal, update secret version in Azure Key Vault (for `maven_cap`) or GitHub Actions Secrets (`DATABRICKS_CLIENT_SECRET`), and re-run failed job. |
| **Malformed / Quarantined Records (`ops_quarantine_records`)** | 0 min (zero silent drops; raw payloads preserved) | 15–60 min (human-in-the-loop replay) | Truncated JSON, type mismatch, negative price/qty, orphan FK | Records are isolated in Silver quarantine tables and consolidated into `operations.ops_quarantine_records` (`status = 'PENDING'`). Fix upstream or repair payload, replay into landing, update status to `REPLAYED`, and verify in `ops_reconciliation`. |

### Backup & Retention Guardrails
* **Delta Retention:** Never run `VACUUM` with retention below the default 168 hours (7 days) in `prod` so Time Travel and `RESTORE TABLE` remain viable for rollback.
* **Published Event Logs:** Never drop `operations.ldp_batch_event_log` or `operations.ldp_streaming_event_log`; removing published event log tables breaks subsequent Lakeflow pipeline updates.