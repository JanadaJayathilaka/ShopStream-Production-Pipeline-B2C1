-- External Hive tables over the student ETL's full PostgreSQL extracts in HDFS.
-- Each extract is headerless, comma-delimited UTF-8 in the column order below.
-- The supplied source CSV files are loaded into PostgreSQL, never placed here directly.
CREATE DATABASE IF NOT EXISTS shopstream_src;
CREATE EXTERNAL TABLE IF NOT EXISTS shopstream_src.customers (
 customer_id STRING,customer_name STRING,email STRING,city STRING,created_date STRING
) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE LOCATION '/shopstream/landing/customers';
CREATE EXTERNAL TABLE IF NOT EXISTS shopstream_src.products (
 product_id STRING,product_name STRING,category STRING,list_price STRING,product_status STRING
) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE LOCATION '/shopstream/landing/products';
CREATE EXTERNAL TABLE IF NOT EXISTS shopstream_src.orders (
 order_id STRING,customer_id STRING,order_date STRING,order_status STRING
) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE LOCATION '/shopstream/landing/orders';
CREATE EXTERNAL TABLE IF NOT EXISTS shopstream_src.order_items (
 order_item_id STRING,order_id STRING,product_id STRING,quantity STRING,unit_price STRING,discount_pct STRING,net_amount STRING
) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE LOCATION '/shopstream/landing/order_items';
CREATE EXTERNAL TABLE IF NOT EXISTS shopstream_src.payments (
 payment_id STRING,order_id STRING,amount STRING,payment_date STRING,payment_status STRING
) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE LOCATION '/shopstream/landing/payments';
-- Also correct metadata when this DDL is rerun against older tables that skipped CSV headers.
ALTER TABLE shopstream_src.customers SET TBLPROPERTIES ('skip.header.line.count'='0');
ALTER TABLE shopstream_src.products SET TBLPROPERTIES ('skip.header.line.count'='0');
ALTER TABLE shopstream_src.orders SET TBLPROPERTIES ('skip.header.line.count'='0');
ALTER TABLE shopstream_src.order_items SET TBLPROPERTIES ('skip.header.line.count'='0');
ALTER TABLE shopstream_src.payments SET TBLPROPERTIES ('skip.header.line.count'='0');
