CREATE TABLE IF NOT EXISTS shopstream_gold.fact_sales (
 order_item_id STRING,order_id STRING,customer_key STRING,product_key STRING,date_key INT,
 quantity INT,unit_price DECIMAL(18,2),gross_amount DECIMAL(18,2),discount_amount DECIMAL(18,2),net_amount DECIMAL(18,2)
) STORED AS ORC;
