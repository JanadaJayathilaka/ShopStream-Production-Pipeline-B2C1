-- Run against the shopstream PostgreSQL database before either load script.
-- Types and column order match datasets/batch_01 and datasets/batch_02.
CREATE TABLE IF NOT EXISTS public.customers (
    customer_id text PRIMARY KEY,
    customer_name text NOT NULL,
    email text NOT NULL,
    city text NOT NULL,
    created_date date NOT NULL
);

CREATE TABLE IF NOT EXISTS public.products (
    product_id text PRIMARY KEY,
    product_name text NOT NULL,
    category text NOT NULL,
    list_price numeric(18,2) NOT NULL CHECK (list_price >= 0),
    product_status text NOT NULL CHECK (product_status IN ('ACTIVE', 'INACTIVE'))
);

CREATE TABLE IF NOT EXISTS public.orders (
    order_id text PRIMARY KEY,
    customer_id text NOT NULL REFERENCES public.customers(customer_id),
    order_date date NOT NULL,
    order_status text NOT NULL CHECK (order_status IN ('COMPLETED', 'PENDING', 'CANCELLED'))
);

CREATE TABLE IF NOT EXISTS public.order_items (
    order_item_id text PRIMARY KEY,
    order_id text NOT NULL REFERENCES public.orders(order_id),
    product_id text NOT NULL REFERENCES public.products(product_id),
    quantity integer NOT NULL CHECK (quantity > 0),
    unit_price numeric(18,2) NOT NULL CHECK (unit_price >= 0),
    discount_pct numeric(5,2) NOT NULL CHECK (discount_pct BETWEEN 0 AND 100),
    net_amount numeric(18,2) NOT NULL CHECK (net_amount >= 0)
);

CREATE TABLE IF NOT EXISTS public.payments (
    payment_id text PRIMARY KEY,
    order_id text NOT NULL UNIQUE REFERENCES public.orders(order_id),
    amount numeric(18,2) NOT NULL CHECK (amount >= 0),
    payment_date date NOT NULL,
    payment_status text NOT NULL CHECK (payment_status IN ('PAID', 'PENDING'))
);
