-- Run after each full refresh. Compare counts with PostgreSQL validation and
-- validation/expected_metrics.json for the active batch.
SELECT 'src_customers' AS stage,COUNT(*) AS row_count FROM shopstream_src.customers
UNION ALL SELECT 'bronze_customers',COUNT(*) FROM shopstream_bronze.customers
UNION ALL SELECT 'silver_customers',COUNT(*) FROM shopstream_silver.customers
UNION ALL SELECT 'src_products',COUNT(*) FROM shopstream_src.products
UNION ALL SELECT 'bronze_products',COUNT(*) FROM shopstream_bronze.products
UNION ALL SELECT 'silver_products',COUNT(*) FROM shopstream_silver.products
UNION ALL SELECT 'src_orders',COUNT(*) FROM shopstream_src.orders
UNION ALL SELECT 'bronze_orders',COUNT(*) FROM shopstream_bronze.orders
UNION ALL SELECT 'silver_orders',COUNT(*) FROM shopstream_silver.orders
UNION ALL SELECT 'src_order_items',COUNT(*) FROM shopstream_src.order_items
UNION ALL SELECT 'bronze_order_items',COUNT(*) FROM shopstream_bronze.order_items
UNION ALL SELECT 'silver_order_items',COUNT(*) FROM shopstream_silver.order_items
UNION ALL SELECT 'src_payments',COUNT(*) FROM shopstream_src.payments
UNION ALL SELECT 'bronze_payments',COUNT(*) FROM shopstream_bronze.payments
UNION ALL SELECT 'silver_payments',COUNT(*) FROM shopstream_silver.payments
UNION ALL SELECT 'fact_sales',COUNT(*) FROM shopstream_gold.fact_sales
UNION ALL SELECT 'mart_customer_summary',COUNT(*) FROM shopstream_mart.customer_summary
UNION ALL SELECT 'mart_daily_sales',COUNT(*) FROM shopstream_mart.daily_sales
UNION ALL SELECT 'mart_monthly_category_sales',COUNT(*) FROM shopstream_mart.monthly_category_sales;

-- Each query below must return no rows or zero violations, as noted.
-- Fact sales grain and uniqueness:
SELECT order_item_id,COUNT(*) AS n FROM shopstream_gold.fact_sales GROUP BY order_item_id HAVING COUNT(*)>1;
-- Every mart must reconcile to the fact at total net revenue (zero difference).
SELECT 'daily_sales' AS mart, f.net_revenue AS fact_net, m.net_revenue AS mart_net,
       f.net_revenue-m.net_revenue AS difference
FROM (SELECT SUM(net_amount) AS net_revenue FROM shopstream_gold.fact_sales) f
CROSS JOIN (SELECT SUM(net_revenue) AS net_revenue FROM shopstream_mart.daily_sales) m
UNION ALL
SELECT 'monthly_category_sales', f.net_revenue, m.net_revenue, f.net_revenue-m.net_revenue
FROM (SELECT SUM(net_amount) AS net_revenue FROM shopstream_gold.fact_sales) f
CROSS JOIN (SELECT SUM(net_revenue) AS net_revenue FROM shopstream_mart.monthly_category_sales) m
UNION ALL
SELECT 'customer_summary', f.net_revenue, m.net_revenue, f.net_revenue-m.net_revenue
FROM (SELECT SUM(net_amount) AS net_revenue FROM shopstream_gold.fact_sales) f
CROSS JOIN (SELECT SUM(lifetime_value) AS net_revenue FROM shopstream_mart.customer_summary) m;
-- Every mart must count distinct orders at its own grain (zero difference).
-- A mart that counts order lines instead of orders fails this check.
SELECT 'daily_sales' AS mart, f.orders AS fact_orders, m.orders AS mart_orders,
       f.orders-m.orders AS difference
FROM (SELECT COUNT(*) AS orders FROM
      (SELECT DISTINCT date_key, order_id FROM shopstream_gold.fact_sales) x) f
CROSS JOIN (SELECT SUM(orders_count) AS orders FROM shopstream_mart.daily_sales) m
UNION ALL
SELECT 'monthly_category_sales', f.orders, m.orders, f.orders-m.orders
FROM (SELECT COUNT(*) AS orders FROM
      (SELECT DISTINCT substr(CAST(s.date_key AS STRING),1,6) AS sale_month, p.category AS category, s.order_id AS order_id
       FROM shopstream_gold.fact_sales s JOIN shopstream_gold.dim_product p ON s.product_key=p.product_key) x) f
CROSS JOIN (SELECT SUM(orders_count) AS orders FROM shopstream_mart.monthly_category_sales) m
UNION ALL
SELECT 'customer_summary', f.orders, m.orders, f.orders-m.orders
FROM (SELECT COUNT(*) AS orders FROM
      (SELECT DISTINCT customer_key, order_id FROM shopstream_gold.fact_sales) x) f
CROSS JOIN (SELECT SUM(orders_count) AS orders FROM shopstream_mart.customer_summary) m;
-- No orphan dimensional references:
SELECT COUNT(*) AS orphan_customer_keys FROM shopstream_gold.fact_sales f
LEFT JOIN shopstream_gold.dim_customer c ON f.customer_key=c.customer_key WHERE c.customer_key IS NULL;
SELECT COUNT(*) AS orphan_product_keys FROM shopstream_gold.fact_sales f
LEFT JOIN shopstream_gold.dim_product p ON f.product_key=p.product_key WHERE p.product_key IS NULL;
SELECT COUNT(*) AS orphan_date_keys FROM shopstream_gold.fact_sales f
LEFT JOIN shopstream_gold.dim_date d ON f.date_key=d.date_key WHERE d.date_key IS NULL;
-- Never count cancelled/pending orders in fact sales:
SELECT COUNT(*) AS invalid_status_rows FROM shopstream_gold.fact_sales f
JOIN shopstream_silver.orders o ON f.order_id=o.order_id WHERE o.order_status <> 'COMPLETED';
SELECT COUNT(*) AS unpaid_fact_rows FROM shopstream_gold.fact_sales f
WHERE NOT EXISTS (SELECT 1 FROM shopstream_silver.payments p
                  WHERE p.order_id=f.order_id AND p.payment_status='PAID');
-- Financial consistency (per line within 0.01): net_amount must equal
-- quantity x unit_price less discount_pct. discount_amount is derived as
-- gross_amount - net_amount, so compare against the source discount instead.
SELECT COUNT(*) AS wrong_amount_rows FROM shopstream_gold.fact_sales f
JOIN shopstream_silver.order_items i ON f.order_item_id=i.order_item_id
WHERE ABS(CAST(i.quantity*i.unit_price*(100-i.discount_pct)/100 - f.net_amount AS DOUBLE)) > 0.01;
