"""Integration tests for the ShopStream HBase-backed REST API (Phase 8).

Runs directly against the published HBase generation (no mocks, no Hive queries).
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

from fastapi.testclient import TestClient

API_DIR = Path(__file__).resolve().parent.parent
if str(API_DIR) not in sys.path:
    sys.path.insert(0, str(API_DIR))

from main import app, hbase  # noqa: E402

client = TestClient(app)
MONEY_RE = re.compile(r"^\d+\.\d{2}$")


def test_health_returns_published_generation():
    resp = client.get("/api/v1/health")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["status"] == "ok"
    assert body["data_generation"].startswith("gen_")


def test_daily_sales_200_400_404():
    # Find a real published date directly from HBase so test works across batch_01 & batch_02
    active = hbase.get_active_generation()
    rows = hbase.scan_prefix(active["sales_daily_table"], "202")
    assert len(rows) > 0
    sample_date, expected = rows[0]

    # 200 OK
    resp = client.get(f"/api/v1/sales/daily?date={sample_date}")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["date"] == sample_date
    assert body["orders_count"] == int(expected["m:orders_count"])
    assert body["units_sold"] == int(expected["m:units_sold"])
    assert isinstance(body["net_revenue"], str)
    assert MONEY_RE.match(body["net_revenue"])

    # 400 Bad Request
    bad = client.get("/api/v1/sales/daily?date=15-01-2026")
    assert bad.status_code == 400

    bad_calendar = client.get("/api/v1/sales/daily?date=2026-02-30")
    assert bad_calendar.status_code == 400

    # 404 Not Found
    missing = client.get("/api/v1/sales/daily?date=1999-01-01")
    assert missing.status_code == 404


def test_customer_summary_200_404():
    active = hbase.get_active_generation()
    rows = hbase.scan_prefix(active["customer_summary_table"], "C")
    assert len(rows) > 0
    sample_cid, expected = rows[0]

    # 200 OK
    resp = client.get(f"/api/v1/customers/{sample_cid}/summary")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["customer_id"] == sample_cid
    assert body["customer_name"] == expected["p:customer_name"]
    assert body["orders_count"] == int(expected["m:orders_count"])
    assert body["units_purchased"] == int(expected["m:units_purchased"])
    assert isinstance(body["lifetime_value"], str)
    assert MONEY_RE.match(body["lifetime_value"])

    # 404 Not Found
    missing = client.get("/api/v1/customers/C99999/summary")
    assert missing.status_code == 404


def test_monthly_category_sales_200_400_404():
    active = hbase.get_active_generation()
    rows = hbase.scan_prefix(active["category_monthly_table"], "202")
    assert len(rows) > 0
    sample_month = rows[0][0].split("#", 1)[0]

    # 200 OK
    resp = client.get(f"/api/v1/sales/categories?month={sample_month}")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["month"] == sample_month
    assert len(body["categories"]) > 0
    for item in body["categories"]:
        assert isinstance(item["orders_count"], int)
        assert isinstance(item["units_sold"], int)
        assert isinstance(item["net_revenue"], str)
        assert MONEY_RE.match(item["net_revenue"])

    # 400 Bad Request
    bad = client.get("/api/v1/sales/categories?month=2026-9")
    assert bad.status_code == 400

    # 404 Not Found
    missing = client.get("/api/v1/sales/categories?month=1999-01")
    assert missing.status_code == 404

