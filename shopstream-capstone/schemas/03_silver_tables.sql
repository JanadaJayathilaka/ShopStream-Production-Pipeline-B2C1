CREATE DATABASE IF NOT EXISTS shopstream_silver;
CREATE TABLE IF NOT EXISTS shopstream_silver.customers (customer_id STRING,customer_name STRING,email STRING,city STRING,created_date DATE) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_silver.products (product_id STRING,product_name STRING,category STRING,list_price DECIMAL(18,2),product_status STRING) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_silver.orders (order_id STRING,customer_id STRING,order_date DATE,order_status STRING) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_silver.order_items (order_item_id STRING,order_id STRING,product_id STRING,quantity INT,unit_price DECIMAL(18,2),discount_pct DECIMAL(5,2),net_amount DECIMAL(18,2)) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_silver.payments (payment_id STRING,order_id STRING,amount DECIMAL(18,2),payment_date DATE,payment_status STRING) STORED AS ORC;
