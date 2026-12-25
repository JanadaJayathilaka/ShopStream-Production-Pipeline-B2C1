# Transactional data dictionary

All dates are `yyyy-MM-dd`. CSV files have header rows and UTF-8 encoding. Strings do not contain embedded commas.

The CSV files are source fixtures for the PostgreSQL operational database. The
student ETL exports the complete current PostgreSQL tables to headerless HDFS
landing files with the same column order. Hive external source tables read those
HDFS extracts, not the original files. Numeric and date types are enforced in
PostgreSQL; the source Hive external tables deliberately read fields as strings.

| Table | Primary key | Columns | Notes |
|---|---|---|---|
| customers | customer_id | customer_id, customer_name, email, city, created_date | Customer dimension source |
| products | product_id | product_id, product_name, category, list_price, product_status | Product dimension source |
| orders | order_id | order_id, customer_id, order_date, order_status | COMPLETED / PENDING / CANCELLED |
| order_items | order_item_id | order_item_id, order_id, product_id, quantity, unit_price, discount_pct, net_amount | Net amount already discounted |
| payments | payment_id | payment_id, order_id, amount, payment_date, payment_status | PAID / PENDING |

## Data contract
- PostgreSQL source monetary fields use NUMERIC(18,2); Silver/Gold monetary fields use DECIMAL(18,2) in Hive and mart totals use DECIMAL(20,2).
- `discount_pct` is percentage from 0 to 100, not fractional.
- Completed paid orders count toward sales; other statuses are excluded from `fact_sales`.
- `orders` joins to customers by `customer_id`; `order_items` joins to orders and products; payments join to orders.
- The supplied source snapshot has one payment record per order with a payment record.
- Payments are at **order level**; do not join payment records into line-level facts and SUM payment.amount over lines (fanout error).
- Data in batch_02 consists of **new** order IDs only; a correction/replay is part of the oral defence, not the included CSV data.
