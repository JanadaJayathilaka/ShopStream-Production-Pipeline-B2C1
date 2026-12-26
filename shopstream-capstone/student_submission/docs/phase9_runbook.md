# Phase 9 Runbook: Automate, Batch 02, Replay & Failure Recovery

Make sure **Hive** and **HBase** (plus HBase REST Gateway on port `8080`) are started before running the Master DAG:

```powershell
cd "d:\Programming\Data Eng ZUU Crew\Bootcamp 02\data-pipelines-bootcamp\labs\bigdata-learning-cluster"
docker compose start hive-metastore hive-server hbase-master hbase-regionserver
docker exec -d bigdata-learning-cluster-hbase-master-1 hbase rest start -p 8080 --infoport 8085
```

Register `shopstream_07_api_verify` in **WSL `(airflow_venv)`** and unpause all 8 DAGs (`00` through `07`) in Airflow UI (`http://localhost:8080`):
```bash
export AIRFLOW_HOME=~/airflow
export AIRFLOW__CORE__DAGS_FOLDER="/mnt/d/Programming/Data Eng ZUU Crew/Bootcamp 02/capstone 01/Capstone/shopstream-capstone/student_submission/airflow/dags"
airflow dags reserialize
```

---

## Step 1: Load `batch_02` into PostgreSQL & Run the Full Master Pipeline (Section 10.1)

In **PowerShell** (from `shopstream-capstone/`):
```powershell
cd "d:\Programming\Data Eng ZUU Crew\Bootcamp 02\capstone 01\Capstone\shopstream-capstone"
$env:PGPASSWORD = "your_postgres_password"
psql -h localhost -U postgres -X -v ON_ERROR_STOP=1 -d shopstream -f postgres/03_load_batch_02.sql
psql -h localhost -U postgres -X -v ON_ERROR_STOP=1 -d shopstream -f postgres/04_validate_source.sql | Tee-Object -FilePath student_submission/logs/phase9_batch02_pg_validation.txt
```

Now trigger **`shopstream_00_master_pipeline`** in Airflow UI (`http://localhost:8080`).
Confirm all 7 child DAGs (`01` → `07`) turn green and verify the **After batch 02** expected metrics in `student_submission/logs/`:
- Customers: `300`, Products: `60`, Orders: `1,200`, Order items: `3,039`, Payments: `1,095`
- Completed paid orders: `1,021`, `fact_sales` rows: `2,588`, Net revenue: **`1649642.13`**
- Marts & HBase: `daily_sales` = `289`, `customer_summary` = `287`, `monthly_category_sales` = `50`
- `GET http://localhost:8000/api/v1/health` shows the **new** `data_generation`!

---

## Step 2: Replay Proof (Section 10.2 — Idempotency)

1. Run `03_load_batch_02.sql` a **second time** in PowerShell:
   ```powershell
   psql -h localhost -U postgres -X -v ON_ERROR_STOP=1 -d shopstream -f postgres/03_load_batch_02.sql
   psql -h localhost -U postgres -X -v ON_ERROR_STOP=1 -d shopstream -f postgres/04_validate_source.sql | Tee-Object -FilePath student_submission/logs/phase9_replay_pg_validation.txt
   ```
2. Trigger **`shopstream_00_master_pipeline`** again in Airflow UI.
3. Confirm every count (`1,200`, `2,588`, `289`, `287`, `50`), revenue (`1649642.13`), and API answer stays **identical** (no duplicates!).

---

## Step 3: Failure & Recovery Proof (Section 10.3)

1. Note the current published generation from `curl http://localhost:8000/api/v1/health` (e.g., `gen_A`).
2. **Simulate a controlled failure:** Stop `hive-server` right before triggering (or temporarily point `BRONZE_SQL_SCRIPT` in `02_hive_bronze_dag.py` to a nonexistent file like `hive_queries/MISSING_FILE.sql`):
   ```powershell
   docker stop bigdata-learning-cluster-hive-server-1
   ```
3. Trigger **`shopstream_00_master_pipeline`** in Airflow UI:
   - `trigger_01_extract_pg_to_hdfs` succeeds.
   - `trigger_02_hive_bronze` **fails**.
   - **Verify containment:** `03_silver`, `04_gold`, `05_marts`, `06_hbase`, and `07_api_verify` are **never triggered** (`upstream_failed`).
   - **Verify API availability:** `curl http://localhost:8000/api/v1/health` **still returns `200 OK` with `gen_A`** (last good published generation untouched!).
   - Screenshot the Airflow Graph + `curl` output as evidence.
4. **Recover & Retry:** Start `hive-server` back up (`docker start bigdata-learning-cluster-hive-server-1`), wait ~30s until healthy, then trigger **`shopstream_00_master_pipeline`** again:
   - All 7 stages succeed and publish a new generation `gen_B`!
   - Confirm `curl http://localhost:8000/api/v1/health` now shows `gen_B`.

