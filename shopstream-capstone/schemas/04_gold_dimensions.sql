CREATE DATABASE IF NOT EXISTS shopstream_gold;
CREATE TABLE IF NOT EXISTS shopstream_gold.dim_customer (customer_key STRING,customer_id STRING,customer_name STRING,city STRING,created_date DATE) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_gold.dim_product (product_key STRING,product_id STRING,product_name STRING,category STRING,list_price DECIMAL(18,2),product_status STRING) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_gold.dim_date (date_key INT,full_date DATE,calendar_year INT,calendar_month INT,day_of_month INT) STORED AS ORC;
