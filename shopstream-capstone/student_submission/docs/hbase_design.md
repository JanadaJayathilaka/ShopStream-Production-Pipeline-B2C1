# Phase 7: HBase 2.6.2 Serving Design & HFile Bulk Load

## Environment & Versions
- **HBase:** Apache HBase `2.6.2` (`openeuler/hbase:2.6.2-oe2403sp1` — `hbase-master` + `hbase-regionserver`)
- **HDFS:** Apache Hadoop `3.4.1` HA (`hdfs://mycluster`)
- **ZooKeeper:** Apache ZooKeeper `3.9.3` (3-node ensemble `zk1:2181,zk2:2181,zk3:2181`)
- **Bulk Load Tools:** `org.apache.hadoop.hbase.mapreduce.ImportTsv` (`-Dimporttsv.bulk.output=...`) + `hbase completebulkload` (`BulkLoadHFilesTool`)

---

## 1. Table, Row-Key, Column-Family & Pre-Split Design

Each pipeline run writes to a **new generation** `<gen>` (e.g., `gen_20261226_214500`). All values are stored as UTF-8 strings (monetary amounts formatted to exact 2-decimal strings such as `"1377037.23"` to avoid binary floating-point rounding in JSON).

| Table (`*__<gen>`) | Access Pattern | Row Key | Column Families & Qualifiers | Pre-Split Keys (Regions) |
|---|---|---|---|---|
| `sales_daily__<gen>` | Exact date lookup (`GET /api/v1/sales/daily?date=YYYY-MM-DD`) | `YYYY-MM-DD` (e.g. `2026-01-15`) | `m`: `orders_count`, `units_sold`, `net_revenue` | `['2026-04-01', '2026-07-01', '2026-10-01']` (4 quarterly regions) |
| `customer_summary__<gen>` | Exact customer lookup (`GET /api/v1/customers/{id}/summary`) | `customer_id` (e.g. `C00001`) | `p`: `customer_name`<br>`m`: `orders_count`, `units_purchased`, `lifetime_value` | `['C00100', 'C00200']` (3 evenly balanced key ranges) |
| `category_monthly__<gen>` | Prefix scan by month (`GET /api/v1/sales/categories?month=YYYY-MM`) | `YYYY-MM#<category>` (e.g. `2026-09#Electronics`) | `m`: `orders_count`, `units_sold`, `net_revenue` | `['2026-04', '2026-07', '2026-10']` (4 quarterly regions) |
| `shopstream_meta` | Active generation pointer (read by REST API on every request) | `active` | `meta`: `generation`, `sales_daily_table`, `customer_summary_table`, `category_monthly_table`, `published_at_utc`, `run_id` | 1 region (metadata only) |

### Design Rationale
- **Row Keys:**
  - `YYYY-MM-DD` enables O(1) point `Get` for daily sales and natural lexicographical date ordering for range scans.
  - `customer_id` (`C00001`–`C00300`) provides O(1) point `Get` with uniform distribution across pre-split regions.
  - `YYYY-MM#<category>` groups all categories for a given month contiguously in HBase so a single `Scan` with prefix `2026-09#` retrieves every category in one sequential read.
- **Column Families:**
  - Kept minimal (1–2 per table) to avoid flush/compaction amplification.
  - `customer_summary` separates profile attributes (`p:customer_name`) from numeric metrics (`m:*`) so metric-only scans avoid reading profile bytes.
  - `VERSIONS => 1` and `BLOOMFILTER => 'ROW'` minimize storage overhead and accelerate `404` negative lookups.
- **Pre-Splitting:** Prevents write hotspotting on a single initial region and demonstrates HFile partitioning across multiple table regions during `ImportTsv`.

---

## 2. Mart Export & HFile Bulk Load Flow (Zero Row-by-Row `put`s)

1. **Export Validated Hive Marts to HDFS Staging:**
   - Tab-delimited (`\t`), headerless UTF-8 files under `/shopstream/mart_export/<gen>/<mart>/part-00000.tsv`.
2. **Pre-Create Versioned HBase Tables:**
   - Creates `sales_daily__<gen>`, `customer_summary__<gen>`, `category_monthly__<gen>` with pre-split boundaries.
3. **Generate HBase-Compatible Sorted HFiles:**
   - Runs `hbase org.apache.hadoop.hbase.mapreduce.ImportTsv` with `-Dimporttsv.bulk.output=/shopstream/hfiles/<gen>/<mart>`, which sorts keys and partitions HFiles to match the pre-split regions.
4. **Bulk Load HFiles into HBase:**
   - Runs `hbase completebulkload /shopstream/hfiles/<gen>/<mart> <table_name>` (`BulkLoadHFilesTool`), atomically moving HFiles into HBase's `/hbase/data/default/<table_name>` region directories without touching the Write-Ahead Log (WAL) or MemStore.
5. **Reconcile Against Hive Marts Before Publishing:**
   - Verifies exact row counts, exact total `net_revenue` / `lifetime_value` (`DECIMAL(20,2)`), and sample row cell values for all 3 tables.
6. **Atomic Generation Pointer Switch:**
   - Only after all 3 tables pass reconciliation, updates `shopstream_meta` row `active` to point at `<gen>`.
   - If any upstream or bulk-load step fails, `shopstream_meta` remains pinned to the **previous good generation**, so the REST API never serves partial or broken data.

