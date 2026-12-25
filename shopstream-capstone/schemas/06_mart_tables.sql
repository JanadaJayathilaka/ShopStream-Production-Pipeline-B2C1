CREATE DATABASE IF NOT EXISTS shopstream_mart;
CREATE TABLE IF NOT EXISTS shopstream_mart.daily_sales (sale_date STRING,orders_count BIGINT,units_sold BIGINT,net_revenue DECIMAL(20,2)) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_mart.monthly_category_sales (sale_month STRING,category STRING,orders_count BIGINT,units_sold BIGINT,net_revenue DECIMAL(20,2)) STORED AS ORC;
CREATE TABLE IF NOT EXISTS shopstream_mart.customer_summary (customer_id STRING,customer_name STRING,orders_count BIGINT,units_purchased BIGINT,lifetime_value DECIMAL(20,2)) STORED AS ORC;
