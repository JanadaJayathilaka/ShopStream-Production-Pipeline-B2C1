# ShopStream Analytical Serving REST API (Phase 8)

FastAPI service that answers analytical queries directly from the active published **HBase 2.6.2** generation (`shopstream_meta` → `sales_daily__<gen>`, `customer_summary__<gen>`, `category_monthly__<gen>`). It **never** queries Hive.

---

## 1. Start the HBase REST Gateway (One-Time per Container Start)
Start HBase 2.6.2's built-in REST Gateway on port `8080` (info port `8085`) inside `hbase-master`:

```powershell
docker exec -d bigdata-learning-cluster-hbase-master-1 hbase rest start -p 8080 --infoport 8085
```

Verify it is responding (wait ~5 seconds):
```powershell
docker exec bigdata-learning-cluster-hbase-master-1 curl -s http://127.0.0.1:8080/version
```

---

## 2. Install Dependencies & Start the FastAPI Server
From `shopstream-capstone/student_submission/api/` (PowerShell or WSL):

```powershell
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

Interactive OpenAPI docs: `http://localhost:8000/docs`

---

## 3. Sample `curl` Calls

```bash
# 1. Health & active published generation (200 OK, or 503 if unpublished)
curl -i "http://localhost:8000/api/v1/health"

# 2. Daily sales by exact date (200 OK)
curl -i "http://localhost:8000/api/v1/sales/daily?date=2026-01-15"

# 3. Customer summary (200 OK)
curl -i "http://localhost:8000/api/v1/customers/C00001/summary"

# 4. Monthly category sales (200 OK)
curl -i "http://localhost:8000/api/v1/sales/categories?month=2026-09"

# 5. Error handling examples (400 Bad Request & 404 Not Found)
curl -i "http://localhost:8000/api/v1/sales/daily?date=15-01-2026"
curl -i "http://localhost:8000/api/v1/sales/categories?month=2026-9"
curl -i "http://localhost:8000/api/v1/sales/daily?date=1999-01-01"
curl -i "http://localhost:8000/api/v1/customers/C99999/summary"
```

---

## 4. Run Automated Tests Against Published HBase Data
From `shopstream-capstone/student_submission/api/`:

```powershell
pytest -v
```

