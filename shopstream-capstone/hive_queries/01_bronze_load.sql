INSERT OVERWRITE TABLE shopstream_bronze.customers SELECT * FROM shopstream_src.customers;
INSERT OVERWRITE TABLE shopstream_bronze.products SELECT * FROM shopstream_src.products;
INSERT OVERWRITE TABLE shopstream_bronze.orders SELECT * FROM shopstream_src.orders;
INSERT OVERWRITE TABLE shopstream_bronze.order_items SELECT * FROM shopstream_src.order_items;
INSERT OVERWRITE TABLE shopstream_bronze.payments SELECT * FROM shopstream_src.payments;
