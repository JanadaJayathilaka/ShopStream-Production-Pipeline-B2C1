# Capstone Project 01 | ShopStream Data Engineering Capstone

## Business scenario and architecture

ShopStream is a fictional retailer. Its operational transactions live in PostgreSQL; the business needs reliable sales reporting and low-latency analytical APIs. Build, operate and validate this pipeline using the synthetic datasets in this repository:

**Transactional CSV files → PostgreSQL operational database → student-selected ETL/orchestration tool → HDFS extracts → Hive Bronze → Hive Silver → Hive Gold dimensional warehouse → Hive analytical marts → HBase HFile bulk load → HBase-backed REST API.**

The CSVs are fixtures for PostgreSQL, **not HDFS landing files**. PostgreSQL simulates the company's operational database. HDFS holds ETL extracts and Hive data; the Hive metastore holds table definitions and locations. HBase serves validated marts. Analytical API requests must read HBase, not run Hive SQL.

## Responsibilities

| Instructor supplies | Students implement |
|---|---|
| Transactional CSV snapshots, PostgreSQL DDL and repeatable source loaders | PostgreSQL setup, source loads and validation |
| Source dictionary; Hive source, Bronze, Silver, Gold and mart DDL; executable transformations and business rules | ETL tool choice and rationale; PostgreSQL extraction to HDFS; automated, dependency-aware execution of the supplied Hive SQL |
| Expected metrics, HBase access patterns and REST contract | Reconciliation, logs, retries, safe reruns, HBase design and genuine HFile bulk load, REST API and tests |

The dimensional model and core Hive transformations are provided. Your work is to integrate, schedule, troubleshoot, validate and operate them. Manual SQL execution helps during development but is not the final pipeline. Do not substitute row-by-row HBase `put` operations for HFile bulk loading.

## Repository map

```text
datasets/batch_01/             Initial CSV snapshot: five source tables
datasets/batch_02/             Additional orders, order_items and payments
postgres/                      PostgreSQL database DDL, source loaders, validation
schemas/01_source_tables.sql   Hive external metadata over ETL output in HDFS
schemas/02_bronze_tables.sql   Hive Bronze ORC tables
schemas/03_silver_tables.sql   Hive Silver typed tables
schemas/04_gold_dimensions.sql Predefined dimensions
schemas/05_gold_facts.sql      Predefined sales fact
schemas/06_mart_tables.sql     Predefined analytical marts
hive_queries/                  Supplied full-refresh transformations, 01 to 05
specifications/                Source dictionary, pipeline, HBase and API contracts
validation/                    Hive quality checks and expected batch metrics
student_submission/            Your workflow, loader, API and run evidence
```

## Prerequisites and data contract

Use a working PostgreSQL server and `psql` client, version 9.6 or later (the loaders use `ON CONFLICT` and `postgres/00_create_database.sql` uses `\gexec`; tested with PostgreSQL 16). Cloudera QuickStart does not include a suitable PostgreSQL, so run it on your laptop or in Docker. You also need HDFS, HiveServer2/Beeline and metastore, HBase, and a compatible MapReduce/HFile bulk-load mechanism. The PostgreSQL role needs database/table creation rights, or administrator assistance. Record your actual versions, URLs and service settings. Keep credentials out of the repository. Choose an ETL/orchestration tool, such as Apache NiFi or Apache Airflow; neither is mandatory.

Run sample `psql` commands **from the repository root** because `\copy` paths are relative to the client working directory. SQL assumes the PostgreSQL `public` schema, the Hive databases in the supplied DDL and HDFS paths under `/shopstream`.

The Hive jobs use `INSERT OVERWRITE` full refreshes. Every ETL run must export **all current PostgreSQL rows** from each source table and replace the prior HDFS extract. Do not append another full snapshot. Keep source writes quiescent during an assessment extract or use a consistent PostgreSQL snapshot across the five tables. Production CDC, deletes, late arrivals and Type 2 history are outside the supplied SQL; discuss them in your submission.

### Required HDFS extract format

| HDFS landing directory | PostgreSQL table | Exact column order |
|---|---|---|
| `/shopstream/landing/customers` | `public.customers` | `customer_id,customer_name,email,city,created_date` |
| `/shopstream/landing/products` | `public.products` | `product_id,product_name,category,list_price,product_status` |
| `/shopstream/landing/orders` | `public.orders` | `order_id,customer_id,order_date,order_status` |
| `/shopstream/landing/order_items` | `public.order_items` | `order_item_id,order_id,product_id,quantity,unit_price,discount_pct,net_amount` |
| `/shopstream/landing/payments` | `public.payments` | `payment_id,order_id,amount,payment_date,payment_status` |

Write **headerless**, comma-delimited UTF-8 text, one row per line, ISO dates (`yyyy-MM-dd`) and decimal numbers with `.` and no thousands separators. Add no index or metadata columns. The Hive `FIELDS TERMINATED BY ','` reader is not a general CSV parser. The supplied fields have no embedded commas, quotes or line breaks; if you extend that contract, change the reader consistently. Each landing directory must contain only its current complete extract. Multiple headerless part files are acceptable; keep temporary files elsewhere. Validate count, schema and completeness before Bronze.

## Implementation phases

### Phase 1: Prepare PostgreSQL

Install or configure PostgreSQL. From the repository root, create the database, create the five relational tables, load batch 01 and run checks:

```bash
psql -X -v ON_ERROR_STOP=1 -d postgres -f postgres/00_create_database.sql
psql -X -v ON_ERROR_STOP=1 -d shopstream -f postgres/01_source_tables.sql
psql -X -v ON_ERROR_STOP=1 -d shopstream -f postgres/02_load_batch_01.sql
psql -X -v ON_ERROR_STOP=1 -d shopstream -f postgres/04_validate_source.sql
```

Add `-h`, `-p` and `-U` as needed. The loaders use client-side `\copy`, temporary staging and transactional primary-key upserts. Rerunning a batch must not add rows. PostgreSQL enforces primary keys, foreign keys, required fields and basic value ranges. The validation queries must show zero key/relationship violations. Batch 01 source counts are **300 customers, 60 products, 1,000 orders, 2,538 order items and 915 payments**. Compare the source-side completed/paid sales query with `validation/expected_metrics.json`.

**Output:** a populated, validated PostgreSQL operational database. Stop on failed loading or validation.

### Phase 2: Select and configure the ETL tool

Choose a suitable ETL/orchestration technology and justify its database extraction, HDFS transfer, Hive execution, monitoring and retry capabilities. Configure PostgreSQL access and any JDBC driver. Build a workflow that extracts all five tables to the HDFS contract above, records run IDs, row counts, duration and errors, and gates downstream stages on success. Show a rerun that safely replaces a complete extract without duplicates.

**Output:** workflow definition, tool rationale, connection/configuration instructions and extraction logs.

### Phase 3: HDFS and Hive Bronze

Create `/shopstream/landing/{customers,products,orders,order_items,payments}` and a separate extraction staging area in HDFS. Have your ETL workflow write current PostgreSQL extracts, then compare HDFS and PostgreSQL counts for **each** table. Run the supplied Hive DDL in numbered order as one-time infrastructure setup. For example:

```bash
beeline -u 'jdbc:hive2://localhost:10000/default' -f schemas/01_source_tables.sql
```

Run `schemas/02_bronze_tables.sql` through `schemas/06_mart_tables.sql` the same way, adapting connection settings. The `shopstream_src` **external tables are metadata pointing at HDFS landing paths**; creating them does not ingest or copy data. `shopstream_bronze` contains managed ORC tables. Orchestrate `hive_queries/01_bronze_load.sql`, which overwrites Bronze from current extracts. Compare PostgreSQL, HDFS, `shopstream_src` and Bronze counts. Beeline can be used manually for troubleshooting; automate the final run.

**Output:** five populated source external tables and five Bronze tables with PostgreSQL-matching counts.

### Phase 4: Hive Silver

Orchestrate `hive_queries/02_silver_transform.sql` after Bronze checks. The supplied logic casts dates and numbers, validates status and value ranges, and collapses exact replayed rows by business key. Check typed columns, valid records, key uniqueness and rejected-row counts. The included datasets have unique keys and should not lose valid rows. Conflicting versions of one key need a source change timestamp and deterministic winner rule; column-wise `MAX` is not a production CDC strategy.

**Output:** five populated, typed Silver tables and a validation report. Execute and troubleshoot the supplied transformations; rewriting the core SQL is not required.

### Phase 5: Hive Gold

Orchestrate `hive_queries/03_load_dimensions.sql` **before** `hive_queries/04_load_facts.sql`. Load `dim_customer`, `dim_product` and `dim_date`, then `fact_sales`. Fact grain is one line on a **COMPLETED** order with a **PAID** payment. Payment records are at order grain; the fact query uses an order-key set to avoid line fanout.

The predefined model uses deterministic business IDs as `customer_key` and `product_key`, and integer `yyyyMMdd` date keys. These are stable stand-ins for warehouse surrogate keys in this exercise. Check every fact key resolves to a dimension, `order_item_id` is unique, excluded statuses do not appear, and fact rows and `net_amount` reconcile with the PostgreSQL source-side query. Do not redesign the supplied dimensions or facts.

**Output:** populated dimensions and fact with zero orphan keys and reconciled completed/paid sales.

### Phase 6: Analytical marts

Orchestrate `hive_queries/05_refresh_marts.sql` after Gold validation. It overwrites `shopstream_mart.daily_sales`, `monthly_category_sales` and `customer_summary`. Check that each mart's revenue sums to fact revenue, that customer summary totals agree, and that order counts use distinct orders at each mart grain. Compare the current batch with `validation/expected_metrics.json`.

**Output:** validated marts ready for export. Do not publish HBase if mart checks fail.

### Phase 7: HBase HFile bulk loading

Use `specifications/hbase_requirements.md` to identify the mart datasets needed for daily sales, customer summary and monthly category access. Design and justify row keys, column families, region layout and encodings for these access patterns. Export validated Hive mart rows into HDFS staging in a deterministic, documented format. Implement a job that sorts and writes HBase-compatible **HFiles**, then use your HBase version's supported bulk-load mechanism to load pre-created tables/regions. Individual HBase `put` operations do not meet this requirement.

Compare HBase row counts and representative values with Hive marts. Avoid serving mixed generations: load a new generation, validate it, then switch an application-side active-generation pointer or use an equivalent publish-after-validate method. Keep the last good generation until the new one passes checks.

**Output:** HBase design, export and HFile bulk-load implementation, load logs and reconciliation evidence.

### Phase 8: REST API

Build endpoints that read the published HBase generation and follow `specifications/api_contract.md`:

| Request | Result |
|---|---|
| `GET /api/v1/sales/daily?date=2026-01-15` | Daily orders, units and revenue for an exact date |
| `GET /api/v1/customers/C00001/summary` | Customer name, orders, units and lifetime value |
| `GET /api/v1/sales/categories?month=2026-09` | Monthly category rows and metrics |
| `GET /api/v1/health` | Service status and published generation |

Illustrative daily response, **not** a reference metric:

```json
{"date":"2026-01-15","orders_count":12,"units_sold":24,"net_revenue":"1234.56"}
```

Return money as decimal strings. Return `400` for malformed input, `404` for a missing exact date/customer and `503` when no successfully published data is available. See the contract for the monthly response and more examples. Analytical requests must use HBase.

**Output:** API source, startup instructions, sample requests/responses and tests against published HBase data.

### Phase 9: Automate and test the whole pipeline

Deliver one dependency-aware run: **PostgreSQL validation → consistent HDFS extract → Hive source/Bronze checks → Silver → dimensions → fact → marts → mart checks → HDFS export → HFile bulk load → HBase reconciliation → publish generation → API checks**. DDL is one-time setup or a safe setup task; the numbered Hive *queries* are automated run tasks. Log stage status, timings, counts, exceptions and published generation. A failed stage blocks later stages, especially HBase publication. Demonstrate safe retry and recovery.

Then load batch 02 into PostgreSQL and rerun the same workflow:

```bash
psql -X -v ON_ERROR_STOP=1 -d shopstream -f postgres/03_load_batch_02.sql
psql -X -v ON_ERROR_STOP=1 -d shopstream -f postgres/04_validate_source.sql
```

The source must then contain **1,200 orders, 3,039 order items and 1,095 payments**; customers and products remain at 300 and 60. Expected completed/paid orders, fact rows and revenue are **1,021**, **2,588** and **1649642.13**. Rerun both the loaders and workflow: counts, totals and API data must remain unchanged. Simulate a failed refresh and show the API still reads the last successfully published generation.

**Output:** run evidence for batch 01, batch 02, replay and failure recovery.

## Validation and acceptance

Run `postgres/04_validate_source.sql` at source and `validation/quality_checks.sql` in Hive. Use `validation/expected_metrics.json` for batch baselines. Retain reconciliation evidence across PostgreSQL, HDFS, Hive source/Bronze/Silver, Gold fact, each mart, HBase and API. Explain any count difference. Primary and foreign keys are enforced in PostgreSQL; Hive checks cover duplicate fact lines, orphan dimension keys, order status and financial arithmetic.

Acceptance requires source and HDFS/Bronze counts to match; expected completed/paid fact count and revenue; zero invalid relationship/financial checks; mart totals matching facts; HBase counts and values matching marts; required API behaviour; an automated full run; safe replay; failed-stage containment; and verified generation publication. See `specifications/pipeline_requirements.md`.

## Submission deliverables

Place in `student_submission/`: architecture diagram; tool choice and version rationale; PostgreSQL/HDFS/Hive/HBase setup instructions; ETL workflow and configuration without secrets; HBase row-key/column-family design, Hive export and HFile bulk-load code; API project and tests; logs and reconciliation reports for both batches, replay and failure recovery; and production limitations. Preserve the instructor datasets and SQL.

## Assessment (100 points)

PostgreSQL setup and source validation 10; ETL extraction, HDFS contract and orchestration 20; Hive Bronze/Silver/Gold execution 20; marts and reconciliation 15; HBase HFile bulk load and publication 15; HBase-backed API 10; reliability, documentation and demonstration 10.

## Troubleshooting and compatibility

- **Hive loses the first row:** extracts must have no header. `schemas/01_source_tables.sql` sets `skip.header.line.count` to `0`, including when upgrading older metadata. Inspect HDFS files and Hive properties.
- **Bronze differs from PostgreSQL:** check for stale or duplicate part files, headers, column order, partial exports and source snapshot consistency. Inspect `shopstream_src` before Bronze.
- **PostgreSQL load fails:** run `psql` from the repository root with `ON_ERROR_STOP=1`; load batch 01 before batch 02. Foreign-key errors often mean missing parent rows. The transaction must roll back on failure.
- **Silver drops records:** compare extract dates, decimals and statuses with `specifications/data_dictionary.md`. The Hive TEXTFILE reader cannot parse general quoted CSV.
- **Fact/mart totals differ:** inspect completed/paid filtering, dimension joins, distinct order counts and payment fanout. Compare with the PostgreSQL source-side query and `validation/quality_checks.sql`.
- **HBase/API is stale or partial:** check mart export, HFile job, bulk-load completion, HBase reconciliation and active-generation switch. Continue serving the last validated generation after failure.

Hive SQL settings and HBase HFile APIs vary by release. Record tested versions and any minimal compatibility changes. This package deliberately does not include a finished ETL workflow, HBase bulk loader or API.
