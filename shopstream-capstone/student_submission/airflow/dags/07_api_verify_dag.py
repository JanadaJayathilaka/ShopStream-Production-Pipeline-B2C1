from datetime import datetime, timedelta
import json
from pathlib import Path
import sys
import time
from datetime import timezone

# --------------------------------------------------------------------
# Make sure api & include modules can be imported
# --------------------------------------------------------------------

AIRFLOW_DIR = Path(__file__).resolve().parent.parent
SUBMISSION_DIR = AIRFLOW_DIR.parent
API_DIR = SUBMISSION_DIR / "api"
LOG_DIR = SUBMISSION_DIR / "logs"

for p in (str(API_DIR), str(AIRFLOW_DIR / "include")):
    if p not in sys.path:
        sys.path.insert(0, p)

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator

import requests


# --------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------

API_BASE_URL = "http://localhost:8000"


# --------------------------------------------------------------------
# Task Callables
# --------------------------------------------------------------------

def run_api_verification(**context):
    """Verify the published HBase generation is live and accurate via the REST API."""
    from fastapi.testclient import TestClient
    from main import app, hbase

    t0 = time.monotonic()
    run_id = context["run_id"]
    active = hbase.get_active_generation()

    # Pick real keys from the active HBase generation
    daily_rows = hbase.scan_prefix(active["sales_daily_table"], "202")
    cust_rows = hbase.scan_prefix(active["customer_summary_table"], "C")
    cat_rows = hbase.scan_prefix(active["category_monthly_table"], "202")

    assert daily_rows, "No daily_sales rows found in active HBase generation"
    assert cust_rows, "No customer_summary rows found in active HBase generation"
    assert cat_rows, "No category_monthly rows found in active HBase generation"

    sample_date = daily_rows[0][0]
    sample_cid = cust_rows[0][0]
    sample_month = cat_rows[0][0].split("#", 1)[0]

    # Prefer live uvicorn server if reachable; fall back to in-process FastAPI TestClient
    use_live = False
    try:
        r = requests.get(f"{API_BASE_URL}/api/v1/health", timeout=3)
        use_live = r.status_code == 200
    except requests.RequestException:
        use_live = False

    if use_live:
        def _get(path: str):
            resp = requests.get(f"{API_BASE_URL}{path}", timeout=30)
            return resp.status_code, resp.json()
    else:
        tc = TestClient(app)

        def _get(path: str):
            resp = tc.get(path)
            return resp.status_code, resp.json()

    checks = {}

    code, body = _get("/api/v1/health")
    assert code == 200 and body["data_generation"] == active["generation"], (code, body)
    checks["health"] = {"status": code, "body": body}

    code, body = _get(f"/api/v1/sales/daily?date={sample_date}")
    assert code == 200 and body["date"] == sample_date, (code, body)
    checks["daily_sales_200"] = {"status": code, "body": body}

    code, body = _get(f"/api/v1/customers/{sample_cid}/summary")
    assert code == 200 and body["customer_id"] == sample_cid, (code, body)
    checks["customer_summary_200"] = {"status": code, "body": body}

    code, body = _get(f"/api/v1/sales/categories?month={sample_month}")
    assert code == 200 and len(body["categories"]) > 0, (code, body)
    checks["monthly_categories_200"] = {"status": code, "count": len(body["categories"])}

    code_400, _ = _get("/api/v1/sales/daily?date=15-01-2026")
    assert code_400 == 400, code_400
    checks["daily_sales_400"] = {"status": code_400}

    code_404, _ = _get("/api/v1/sales/daily?date=1999-01-01")
    assert code_404 == 404, code_404
    checks["daily_sales_404"] = {"status": code_404}

    report = {
        "run_id": run_id,
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "mode": "live_http" if use_live else "fastapi_testclient",
        "published_generation": active["generation"],
        "hbase_row_counts": {
            "sales_daily": len(daily_rows),
            "customer_summary": len(cust_rows),
            "category_monthly": len(cat_rows),
        },
        "checks": checks,
        "duration_sec": round(time.monotonic() - t0, 3),
        "status": "PASS",
    }

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    safe_run = run_id.replace(":", "_").replace("+", "_")
    out_file = LOG_DIR / f"phase9_api_verify_{safe_run}.json"
    out_file.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"API verification PASSED for generation={active['generation']} -> {out_file}")
    return report


# --------------------------------------------------------------------
# DAG
# --------------------------------------------------------------------

default_args = {
    "owner": "shopstream",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="shopstream_07_api_verify",
    description="Phase 9: Verify published HBase generation through the ShopStream REST API",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["shopstream", "phase8", "phase9", "api"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    verify_api = PythonOperator(
        task_id="verify_rest_api_endpoints",
        python_callable=run_api_verification,
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> verify_api >> end

