# ShopStream Production Pipeline — Architecture & Production Limitations

## 1. End-to-End Architecture Diagram

```mermaid
flowchart LR
    CSV["CSV Fixtures<br/>(batch_01, batch_02)"] --> PG["PostgreSQL 18<br/>(shopstream OLTP)"]
    PG -->|"REPEATABLE READ Snapshot<br/>(Airflow 01_extract)"| HDFS_S["HDFS Staging<br/>/shopstream/staging/<run_id>"]
    HDFS_S -->|"Row-Count Verified<br/>Atomic Replace"| HDFS_L["HDFS Landing<br/>/shopstream/landing/*"]
    HDFS_L -->|"External Table"| H_SRC["Hive 4.0.1<br/>shopstream_src"]
    H_SRC -->|"02_bronze DAG"| H_BRZ["Hive Bronze<br/>(Managed ORC)"]
    H_BRZ -->|"03_silver DAG"| H_SLV["Hive Silver<br/>(Typed & Deduped ORC)"]
    H_SLV -->|"04_gold DAG<br/>Dims -> Fact"| H_GLD["Hive Gold<br/>(dim_* + fact_sales)"]
    H_GLD -->|"05_marts DAG<br/>+ quality_checks.sql"| H_MRT["Hive Marts<br/>(daily, monthly_cat, customer)"]
    H_MRT -->|"06_hbase DAG<br/>TSV -> ImportTsv HFiles<br/>-> completebulkload"| HBASE["HBase 2.6.2<br/>(*__<gen> + shopstream_meta)"]
    HBASE -->|"Active Generation Pointer<br/>(07_api_verify DAG)"| API["FastAPI REST API<br/>:8000/api/v1/*"]
```

## 2. Deployed Component Versions, Hosts & Ports

| Component | Exact Version | Host / Container | Port(s) |
|---|---|---|---|
| **PostgreSQL (OLTP)** | PostgreSQL 18 (Windows) | `localhost` / WSL gateway IP | `5432` |
| **Orchestration** | Apache Airflow 3.x (WSL2 / Python 3.14) | `localhost` | `8080` (Web UI) |
| **HDFS** | Apache Hadoop 3.4.1 HA (`bigdata-learning-cluster`) | `namenode1`, `namenode2`, `datanode1`, `datanode2`, `client` | `9870`, `9871`, `8020` |
| **Hive** | Apache Hive 4.0.1 (Tez local mode + Postgres Metastore) | `hive-server`, `hive-metastore` | `10000`, `9083` |
| **HBase** | Apache HBase 2.6.2 + ZooKeeper 3.9.3 | `hbase-master`, `hbase-regionserver`, `zk1-3` | `16010`, `16030`, `8080` (REST), `2181` |
| **REST API** | FastAPI + Uvicorn (Python) | `localhost` | `8000` |

## 3. Production Limitations & What We Would Change

1. **Full-Refresh Overwrites Instead of CDC / Incremental Ingestion:**
   - *Current limitation:* Every run extracts all 5 PostgreSQL tables in full and overwrites Bronze, Silver, Gold, and Marts. At millions/billions of rows, full-table snapshots become slow and put read load on the OLTP database.
   - *Production change:* Use **Debezium + Kafka** (log-based CDC) or watermarked incremental extracts from a **PostgreSQL read replica**, combined with **date-partitioned Apache Iceberg / Delta Lake** tables so only changed partitions are recomputed.
2. **SCD Type 1 / Exact-Duplicate `MAX()` Collapse in Silver:**
   - *Current limitation:* `02_silver_transform.sql` uses `GROUP BY <pk>` + `MAX(...)`, which only collapses exact duplicate replays and cannot resolve conflicting updates or track historical attribute changes (e.g., a customer changing city).
   - *Production change:* Add a source `updated_at` timestamp + `ROW_NUMBER() OVER (PARTITION BY pk ORDER BY updated_at DESC)` winner rule, and model `dim_customer` / `dim_product` as **SCD Type 2** (`effective_from`, `effective_to`, `is_current`) so historical sales preserve the customer's city at the time of purchase.
3. **Silent Row Filtering Without a Quarantine Table:**
   - *Current limitation:* Invalid rows filtered by Silver's `WHERE` clauses remain in Bronze and are detected via `bronze_rows - silver_rows`, but are not written to a dedicated dead-letter table.
   - *Production change:* Route rejected records into a `shopstream_quarantine` table with `run_id` and `rejection_reason` columns and alert data owners automatically.
4. **Old HBase Generation Cleanup & Direct Cluster Networking:**
   - *Current limitation:* Each run creates new versioned tables (`*__<gen>`) without an automated TTL/retention job to disable and drop generations older than the last N good snapshots.
   - *Production change:* Add a post-publish retention step keeping the latest 3 generations (for instant rollback) and dropping older tables, plus run the REST API on the same VPC/Kubernetes cluster with Kerberos/TLS, Prometheus metrics, and read-only HBase connection pooling.

