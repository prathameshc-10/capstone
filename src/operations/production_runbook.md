# Maven Market Lakehouse — Production Operations Runbook (M-121)

**Workspace:** `https://adb-7405609867279175.15.azuredatabricks.net`  
**Service Principal:** `sp-maven-cicd-deployer` (`cb605fd2-9f4a-4a5a-8fbf-d3ef8cfe2b3c`)  
**Alert Recipients:** `goelkashish467@gmail.com`, `chaudhariprathamesh22@gmail.com`

---

## 1. Daily Health Check Routine (5–10 Minutes)

Run these checks at the start of every shift (substitute `maven_prod` or `maven_test` as needed):

### Check 1: Job & Pipeline Execution Status
```sql
SELECT job_name, run_id, result_state, termination_code, duration_sec, period_start_time
FROM maven_prod.operations.ops_job_runs
ORDER BY period_start_time DESC
LIMIT 15;

SELECT pipeline_name, update_id, run_status, duration_sec, total_output_rows, error_message, ended_at
FROM maven_prod.operations.ops_pipeline_runs
ORDER BY ended_at DESC
LIMIT 10;