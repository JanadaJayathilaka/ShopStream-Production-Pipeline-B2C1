"""ShopStream Analytical Serving REST API (Phase 8).

Serves pre-computed marts directly from the active published HBase generation.
Never executes Hive queries.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
import re
from typing import Any

from fastapi import FastAPI, HTTPException, Query

from hbase_client import HBaseServingClient, ServiceUnavailableError

app = FastAPI(
    title="ShopStream Analytical Serving API",
    version="1.0.0",
    description="Low-latency REST API backed exclusively by published HBase 2.6.2 generations.",
)

hbase = HBaseServingClient()

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
CUSTOMER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{2,32}$")


def _fmt_money(value: str) -> str:
    """Format monetary values as exact 2-decimal strings (e.g. '1234.56')."""
    return f"{Decimal(value):.2f}"


def _require_active_generation() -> dict[str, str]:
    try:
        return hbase.get_active_generation()
    except ServiceUnavailableError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@app.get("/api/v1/health")
def health() -> dict[str, str]:
    active = _require_active_generation()
    return {
        "status": "ok",
        "data_generation": active["generation"],
    }


@app.get("/api/v1/sales/daily")
def get_daily_sales(
    date: str = Query(..., description="Sale date in strict YYYY-MM-DD format"),
) -> dict[str, Any]:
    if not DATE_RE.match(date):
        raise HTTPException(
            status_code=400,
            detail="Invalid date format. Expected YYYY-MM-DD (e.g. 2026-01-15).",
        )
    try:
        datetime.strptime(date, "%Y-%m-%d")
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid calendar date: {date}",
        ) from exc

    active = _require_active_generation()
    try:
        row = hbase.get_row(active["sales_daily_table"], date)
    except ServiceUnavailableError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    if not row:
        raise HTTPException(
            status_code=404,
            detail=f"No daily sales found for date {date}.",
        )

    return {
        "date": date,
        "orders_count": int(row["m:orders_count"]),
        "units_sold": int(row["m:units_sold"]),
        "net_revenue": _fmt_money(row["m:net_revenue"]),
    }


@app.get("/api/v1/customers/{customer_id}/summary")
def get_customer_summary(customer_id: str) -> dict[str, Any]:
    if not CUSTOMER_ID_RE.match(customer_id):
        raise HTTPException(
            status_code=400,
            detail="Invalid customer_id format.",
        )

    active = _require_active_generation()
    try:
        row = hbase.get_row(active["customer_summary_table"], customer_id)
    except ServiceUnavailableError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    if not row:
        raise HTTPException(
            status_code=404,
            detail=f"Customer '{customer_id}' not found in published data.",
        )

    return {
        "customer_id": customer_id,
        "customer_name": row["p:customer_name"],
        "orders_count": int(row["m:orders_count"]),
        "units_purchased": int(row["m:units_purchased"]),
        "lifetime_value": _fmt_money(row["m:lifetime_value"]),
    }


@app.get("/api/v1/sales/categories")
def get_monthly_category_sales(
    month: str = Query(..., description="Month in strict YYYY-MM format"),
) -> dict[str, Any]:
    if not MONTH_RE.match(month):
        raise HTTPException(
            status_code=400,
            detail="Invalid month format. Expected YYYY-MM (e.g. 2026-09).",
        )

    active = _require_active_generation()
    prefix = f"{month}#"
    try:
        rows = hbase.scan_prefix(active["category_monthly_table"], prefix)
    except ServiceUnavailableError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    if not rows:
        raise HTTPException(
            status_code=404,
            detail=f"No category sales found for month {month}.",
        )

    categories = []
    for rk, cells in sorted(rows, key=lambda item: item[0]):
        category_name = rk.split("#", 1)[1] if "#" in rk else rk
        categories.append(
            {
                "category": category_name,
                "orders_count": int(cells["m:orders_count"]),
                "units_sold": int(cells["m:units_sold"]),
                "net_revenue": _fmt_money(cells["m:net_revenue"]),
            }
        )

    return {
        "month": month,
        "categories": categories,
    }

