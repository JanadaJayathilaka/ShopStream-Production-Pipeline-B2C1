-- Run via psql from the repository root; \copy paths are relative to the current directory.
-- Staging plus upsert makes reruns safe. Load parent tables before their children.
BEGIN;
CREATE TEMP TABLE stage_customers (LIKE public.customers) ON COMMIT DROP;
\copy stage_customers (customer_id,customer_name,email,city,created_date) FROM 'datasets/batch_01/customers.csv' WITH (FORMAT csv, HEADER true)
INSERT INTO public.customers (customer_id,customer_name,email,city,created_date)
SELECT customer_id,customer_name,email,city,created_date FROM stage_customers WHERE true
ON CONFLICT (customer_id) DO UPDATE SET customer_name=EXCLUDED.customer_name,email=EXCLUDED.email,city=EXCLUDED.city,created_date=EXCLUDED.created_date;

CREATE TEMP TABLE stage_products (LIKE public.products) ON COMMIT DROP;
\copy stage_products (product_id,product_name,category,list_price,product_status) FROM 'datasets/batch_01/products.csv' WITH (FORMAT csv, HEADER true)
INSERT INTO public.products (product_id,product_name,category,list_price,product_status)
SELECT product_id,product_name,category,list_price,product_status FROM stage_products WHERE true
ON CONFLICT (product_id) DO UPDATE SET product_name=EXCLUDED.product_name,category=EXCLUDED.category,list_price=EXCLUDED.list_price,product_status=EXCLUDED.product_status;

CREATE TEMP TABLE stage_orders (LIKE public.orders) ON COMMIT DROP;
\copy stage_orders (order_id,customer_id,order_date,order_status) FROM 'datasets/batch_01/orders.csv' WITH (FORMAT csv, HEADER true)
INSERT INTO public.orders (order_id,customer_id,order_date,order_status)
SELECT order_id,customer_id,order_date,order_status FROM stage_orders WHERE true
ON CONFLICT (order_id) DO UPDATE SET customer_id=EXCLUDED.customer_id,order_date=EXCLUDED.order_date,order_status=EXCLUDED.order_status;

CREATE TEMP TABLE stage_order_items (LIKE public.order_items) ON COMMIT DROP;
\copy stage_order_items (order_item_id,order_id,product_id,quantity,unit_price,discount_pct,net_amount) FROM 'datasets/batch_01/order_items.csv' WITH (FORMAT csv, HEADER true)
INSERT INTO public.order_items (order_item_id,order_id,product_id,quantity,unit_price,discount_pct,net_amount)
SELECT order_item_id,order_id,product_id,quantity,unit_price,discount_pct,net_amount FROM stage_order_items WHERE true
ON CONFLICT (order_item_id) DO UPDATE SET order_id=EXCLUDED.order_id,product_id=EXCLUDED.product_id,quantity=EXCLUDED.quantity,unit_price=EXCLUDED.unit_price,discount_pct=EXCLUDED.discount_pct,net_amount=EXCLUDED.net_amount;

CREATE TEMP TABLE stage_payments (LIKE public.payments) ON COMMIT DROP;
\copy stage_payments (payment_id,order_id,amount,payment_date,payment_status) FROM 'datasets/batch_01/payments.csv' WITH (FORMAT csv, HEADER true)
INSERT INTO public.payments (payment_id,order_id,amount,payment_date,payment_status)
SELECT payment_id,order_id,amount,payment_date,payment_status FROM stage_payments WHERE true
ON CONFLICT (payment_id) DO UPDATE SET order_id=EXCLUDED.order_id,amount=EXCLUDED.amount,payment_date=EXCLUDED.payment_date,payment_status=EXCLUDED.payment_status;
COMMIT;
