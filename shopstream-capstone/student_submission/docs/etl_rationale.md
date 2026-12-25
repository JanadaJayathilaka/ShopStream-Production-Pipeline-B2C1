# Phase 2: ETL & Orchestration Tool Rationale

## Selected Tool & Environment Versions

| Component | Tool / Version | Host & Port | Role |
|---|---|---|---|
| **Operational Source (OLTP)** | PostgreSQL 16 (Windows) | `localhost:5432` (DB: `shopstream`) | Operational source database |
| **Orchestration & ETL** | Apache Airflow 3.x (WSL / Python 3.14) | `localhost:8080` (UI) | Dependency-aware pipeline orchestration, extraction, logging, retries |
| **Distributed Storage (HDFS)** | Hadoop 2.6 (Cloudera QuickStart 5.13 VM) | `quickstart.cloudera:50070` (WebHDFS), `50075` (DataNode), `8020` (RPC) | Raw landing (`/shopstream/landing/*`) & staging (`/shopstream/staging/*`) |
| **Analytical Warehouse (Hive)** | Hive 1.1 (Cloudera QuickStart 5.13 VM) | `quickstart.cloudera:10000` (HiveServer2), `22` (SSH/Beeline) | External source, Bronze, Silver, Gold, and Mart layers |
| **Serving Store (HBase)** | HBase 1.2 (Cloudera QuickStart 5.13 VM) | `quickstart.cloudera:2181` (ZooKeeper) | Pre-computed serving tables via HFile bulk load |

## Why Apache Airflow

Apache Airflow was selected over ad-hoc shell scripts or GUI-only ETL tools because it provides **code-first DAGs**, **strict dependency enforcement**, **built-in retry policies**, **centralized secret management via Airflow Connections**, and **auditable per-run task logs**—all of which are required for a repeatable production batch pipeline.

### 1. Reading PostgreSQL & Snapshot Consistency
- **Driver / Client:** Python `psycopg2` (`psycopg2-binary`), authenticating via the Airflow Connection `shopstream_postgres` (no credentials in Git).
- **Consistent Snapshot Across All 5 Tables:** All five tables (`customers`, `products`, `orders`, `order_items`, `payments`) are extracted inside **one single PostgreSQL transaction** set to `ISOLATION LEVEL REPEATABLE READ READ ONLY`. PostgreSQL's MVCC snapshot ensures every table is read as of the exact same point in time, preventing referential mismatches (for example, an `order_item` appearing without its parent `order` or `payment`).
- **Format Compliance:** Extraction uses PostgreSQL `COPY (<explicit SELECT in contract column order>) TO STDOUT WITH (FORMAT CSV, HEADER FALSE, NULL '', ENCODING 'UTF8')`, guaranteeing headerless UTF-8 comma-delimited rows, ISO `yyyy-MM-dd` dates, plain `.` decimals without thousands separators, and zero extra metadata columns.

### 2. Writing to HDFS on Hadoop 2.6
- **Protocol:** **WebHDFS REST API** (`http://quickstart.cloudera:50070/webhdfs/v1/...`) over standard HTTP (`requests`), with DataNode redirects resolved via `quickstart.cloudera:50075`.
- **Hadoop 2.6 Compatibility:** WebHDFS is a stable HTTP protocol supported natively by Hadoop 2.6 on Cloudera QuickStart 5.13. Using WebHDFS avoids native Hadoop/JVM client version conflicts between WSL (Python 3.14) and Cloudera's legacy Hadoop 2.6 libraries.
- **Safe Staging & Atomic Replacement:** Every run writes first to `/shopstream/staging/<run_id>/<table>/part-00000.csv`. After verifying that the staged HDFS line count matches PostgreSQL's exact row count for **all five tables**, the task deletes the old `/shopstream/landing/<table>` and renames the staged folder into place (`op=RENAME`). A failed extraction never corrupts the last good landing snapshot, and reruns never leave duplicate files.

### 3. Running Hive Scripts in Order with Dependencies
- Downstream Hive stages (`01_bronze_load.sql` → `02_silver_transform.sql` → `03_load_dimensions.sql` → `04_load_facts.sql` → `05_refresh_marts.sql` → `validation/quality_checks.sql`) are modeled as separate Airflow tasks chained with `>>` operators.
- Each task executes `beeline -u 'jdbc:hive2://localhost:10000/default'` on the Cloudera VM over SSH (`cloudera_ssh`), using Cloudera's native Hive 1.1 client so there are no JDBC driver incompatibilities.

### 4. Recording Run ID, Row Counts, Duration, and Errors
- Every DAG run carries a unique Airflow `run_id`.
- Each stage captures start/end timestamps, elapsed duration (`duration_sec`), per-table PostgreSQL and HDFS row counts, and status/error details—logged both to Airflow's native task logs and to a structured JSON audit file under `student_submission/logs/`.

### 5. Retries and Downstream Failure Isolation
- Tasks use `retries=2` with `retry_delay=timedelta(minutes=1)` to recover automatically from transient network or service blips.
- All downstream tasks use Airflow's default `trigger_rule="all_success"`. If any upstream extraction, validation, Hive, or reconciliation task fails after retries, Airflow marks it `failed` and automatically skips/blocks every downstream stage (`upstream_failed`), guaranteeing that bad or partial data is **never** bulk-loaded or published to HBase.

