-- Data is synthetic, keys are unique. GROUP BY collapses exact repeated extracts.
-- Conflicting versions of a key need a source change timestamp and a deterministic
-- winner rule; MAX on individual columns is not a valid production CDC strategy.
INSERT OVERWRITE TABLE shopstream_silver.customers
SELECT customer_id,MAX(customer_name),MAX(email),MAX(city),CAST(MAX(created_date) AS DATE)
FROM shopstream_bronze.customers WHERE customer_id IS NOT NULL AND customer_id <> '' AND CAST(created_date AS DATE) IS NOT NULL GROUP BY customer_id;
INSERT OVERWRITE TABLE shopstream_silver.products
SELECT product_id,MAX(product_name),MAX(category),CAST(MAX(CAST(list_price AS DECIMAL(18,2))) AS DECIMAL(18,2)),MAX(product_status)
FROM shopstream_bronze.products WHERE product_id <> '' AND CAST(list_price AS DECIMAL(18,2)) >= 0 GROUP BY product_id;
INSERT OVERWRITE TABLE shopstream_silver.orders
SELECT order_id,MAX(customer_id),CAST(MAX(order_date) AS DATE),MAX(order_status)
FROM shopstream_bronze.orders WHERE order_id <> '' AND CAST(order_date AS DATE) IS NOT NULL AND order_status IN ('COMPLETED','PENDING','CANCELLED') GROUP BY order_id;
INSERT OVERWRITE TABLE shopstream_silver.order_items
SELECT order_item_id,MAX(order_id),MAX(product_id),CAST(MAX(CAST(quantity AS INT)) AS INT),CAST(MAX(CAST(unit_price AS DECIMAL(18,2))) AS DECIMAL(18,2)),CAST(MAX(CAST(discount_pct AS DECIMAL(5,2))) AS DECIMAL(5,2)),CAST(MAX(CAST(net_amount AS DECIMAL(18,2))) AS DECIMAL(18,2))
FROM shopstream_bronze.order_items WHERE order_item_id <> '' AND CAST(quantity AS INT)>0 AND CAST(unit_price AS DECIMAL(18,2))>=0 AND CAST(discount_pct AS DECIMAL(5,2)) BETWEEN 0 AND 100 AND CAST(net_amount AS DECIMAL(18,2)) >= 0 GROUP BY order_item_id;
INSERT OVERWRITE TABLE shopstream_silver.payments
SELECT payment_id,MAX(order_id),CAST(MAX(CAST(amount AS DECIMAL(18,2))) AS DECIMAL(18,2)),CAST(MAX(payment_date) AS DATE),MAX(payment_status)
FROM shopstream_bronze.payments WHERE payment_id <> '' AND CAST(payment_date AS DATE) IS NOT NULL AND CAST(amount AS DECIMAL(18,2)) >= 0 AND payment_status IN ('PAID','PENDING') GROUP BY payment_id;
