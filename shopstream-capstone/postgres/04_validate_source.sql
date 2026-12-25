-- Run after each source load and compare with validation/expected_metrics.json.
-- Primary keys and foreign keys are enforced by PostgreSQL; these queries provide evidence.
SELECT 'customers' AS table_name, COUNT(*) AS row_count FROM public.customers
UNION ALL SELECT 'products', COUNT(*) FROM public.products
UNION ALL SELECT 'orders', COUNT(*) FROM public.orders
UNION ALL SELECT 'order_items', COUNT(*) FROM public.order_items
UNION ALL SELECT 'payments', COUNT(*) FROM public.payments
ORDER BY table_name;

-- Every result below must be zero.
SELECT 'customer_pk_duplicates' AS check_name, COUNT(*) AS violations
FROM (SELECT customer_id FROM public.customers GROUP BY customer_id HAVING COUNT(*) > 1) x
UNION ALL SELECT 'product_pk_duplicates', COUNT(*) FROM (SELECT product_id FROM public.products GROUP BY product_id HAVING COUNT(*) > 1) x
UNION ALL SELECT 'order_pk_duplicates', COUNT(*) FROM (SELECT order_id FROM public.orders GROUP BY order_id HAVING COUNT(*) > 1) x
UNION ALL SELECT 'order_item_pk_duplicates', COUNT(*) FROM (SELECT order_item_id FROM public.order_items GROUP BY order_item_id HAVING COUNT(*) > 1) x
UNION ALL SELECT 'payment_pk_duplicates', COUNT(*) FROM (SELECT payment_id FROM public.payments GROUP BY payment_id HAVING COUNT(*) > 1) x
UNION ALL SELECT 'orders_without_customer', COUNT(*) FROM public.orders o LEFT JOIN public.customers c ON o.customer_id=c.customer_id WHERE c.customer_id IS NULL
UNION ALL SELECT 'items_without_order', COUNT(*) FROM public.order_items i LEFT JOIN public.orders o ON i.order_id=o.order_id WHERE o.order_id IS NULL
UNION ALL SELECT 'items_without_product', COUNT(*) FROM public.order_items i LEFT JOIN public.products p ON i.product_id=p.product_id WHERE p.product_id IS NULL
UNION ALL SELECT 'payments_without_order', COUNT(*) FROM public.payments p LEFT JOIN public.orders o ON p.order_id=o.order_id WHERE o.order_id IS NULL
UNION ALL SELECT 'multiple_payments_per_order', COUNT(*) FROM (SELECT order_id FROM public.payments GROUP BY order_id HAVING COUNT(*) > 1) x
ORDER BY check_name;

-- Source-side sales reference, at order-line grain. Compare with fact_sales.
SELECT COUNT(DISTINCT o.order_id) AS completed_paid_orders,
       COUNT(*) AS expected_fact_sales_rows,
       SUM(i.net_amount) AS expected_fact_net_revenue
FROM public.order_items i
JOIN public.orders o ON i.order_id=o.order_id
WHERE o.order_status='COMPLETED'
  AND EXISTS (SELECT 1 FROM public.payments p WHERE p.order_id=o.order_id AND p.payment_status='PAID');
