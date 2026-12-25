# Required REST API contract

Responses must use HBase (not live Hive SQL). Monetary fields are **decimal strings** to avoid floating-point presentation issues.

- `GET /api/v1/sales/daily?date=2026-01-15` → `200 {"date":"2026-01-15","orders_count":12,"units_sold":24,"net_revenue":"1234.56"}` (illustrative values); `404` for missing date.
- `GET /api/v1/customers/C00001/summary` → `200 {"customer_id":"C00001","customer_name":"Customer 001","orders_count":4,"units_purchased":9,"lifetime_value":"654.32"}` (illustrative); `404` if absent.
- `GET /api/v1/sales/categories?month=2026-09` → `200 {"month":"2026-09","categories":[{"category":"Electronics","orders_count":4,"units_sold":10,"net_revenue":"456.78"}]}` (illustrative).
- `GET /api/v1/health` → `200 {"status":"ok","data_generation":"<published batch label>"}`.

Return `400` for invalid input syntax and `503` if serving data has not been successfully published. Include a README explaining API startup and sample `curl` calls.
