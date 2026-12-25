CREATE DATABASE IF NOT EXISTS shopstream_bronze;
CREATE TABLE IF NOT EXISTS shopstream_bronze.customers (customer_id STRING,customer_name STRING,email STRING,city STRING,created_date STRING) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_bronze.products (product_id STRING,product_name STRING,category STRING,list_price STRING,product_status STRING) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_bronze.orders (order_id STRING,customer_id STRING,order_date STRING,order_status STRING) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_bronze.order_items (order_item_id STRING,order_id STRING,product_id STRING,quantity STRING,unit_price STRING,discount_pct STRING,net_amount STRING) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_bronze.payments (payment_id STRING,order_id STRING,amount STRING,payment_date STRING,payment_status STRING) STORED AS ORC;
