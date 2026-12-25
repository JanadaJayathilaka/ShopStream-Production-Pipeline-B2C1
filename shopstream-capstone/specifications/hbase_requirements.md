# HBase serving contract

HBase is a **serving store**, not the analytical computation engine. Source of truth is the validated Hive mart layer.

## Required access patterns
- Daily sales by exact date → e.g. `sales_daily` row key `2026-09-14` with `m:orders_count`, `m:units_sold`, `m:net_revenue`.
- Customer summary by customer ID → `customer_summary` row key `C00001` with `p:customer_name`, `m:orders_count`, `m:units_purchased`, `m:lifetime_value`.
- Monthly category revenue by month and category → `category_monthly` row key `YYYY-MM#category` with `m:orders_count`, `m:units_sold`, `m:net_revenue`.

## Mandatory engineering demonstration
1. Export Hive mart results to HDFS in a deterministic delimiter/schema.
2. Implement generation of HFiles with HBase-compatible key/value encoding and sorting, targeting pre-created tables/regions.
3. Perform HBase **bulk load** using the matching HBase version's bulk-load mechanism.
4. Compare HBase row counts and aggregate samples to Hive marts.
5. Demonstrate repeat-load strategy and a safe approach to publishing a consistent snapshot (for example versioned HBase tables plus an application-side active-version pointer).

Students own the HBase row-key and column-family decisions. The examples above represent access patterns, not fixed solutions. HBase client/MapReduce/bulk-load APIs differ by installed HBase release; document the exact version and approach.
