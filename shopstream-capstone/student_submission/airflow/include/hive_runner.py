"""Reusable SSH + Beeline runner and Hive layer validators (Phases 3-6)."""

from __future__ import annotations

import json
import logging
import os
import re
import stat
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg2

from pg_to_hdfs import LANDING_ROOT, TABLE_SPECS, WebHDFSClient

logger = logging.getLogger(__name__)

CAPSTONE_ROOT = Path(__file__).resolve().parents[3]
BEELINE_BIN = "/opt/hive/bin/beeline"
BEELINE_URL = "jdbc:hive2://localhost:10000/default"
DEFAULT_HIVE_CONTAINER = "bigdata-learning-cluster-hive-server-1"
TABLES = [spec["table"] for spec in TABLE_SPECS]


def _sanitize_run_id(run_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id).strip("_")


def run_hive_container_command(
    hive_params: dict[str, Any],
    command: str,
    timeout: int = 900,
    stdin_text: str | None = None,
) -> str:
    """Execute a command inside the HiveServer2 Docker container via `docker exec`."""
    container = hive_params.get("container", DEFAULT_HIVE_CONTAINER)
    docker_cmd = ["docker", "exec"]
    if stdin_text is not None:
        docker_cmd.append("-i")
    docker_cmd.extend([container, "bash", "-lc", command])
    proc = subprocess.run(
        docker_cmd,
        input=stdin_text,
        stdin=None if stdin_text is not None else subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"Docker Hive command failed (exit={proc.returncode}): {command}\n"
            f"STDERR:\n{proc.stderr}\nSTDOUT:\n{proc.stdout}"
        )
    return proc.stdout


def run_hive_script(hive_params: dict[str, Any], script_rel_path: str) -> dict[str, Any]:
    """Stream a local Hive SQL file from shopstream-capstone/ into Beeline via stdin."""
    t0 = time.monotonic()
    local_sql = CAPSTONE_ROOT / script_rel_path
    if not local_sql.exists():
        raise FileNotFoundError(f"Hive SQL script not found: {local_sql}")
    sql_text = local_sql.read_text(encoding="utf-8").replace("\r\n", "\n") + "\n"
    hive_user = hive_params.get("user", "hive")
    cmd = f"{BEELINE_BIN} -u '{BEELINE_URL}' -n '{hive_user}'"
    logger.info(
        "Streaming Hive script %s into %s",
        local_sql,
        hive_params.get("container", DEFAULT_HIVE_CONTAINER),
    )
    run_hive_container_command(hive_params, cmd, timeout=900, stdin_text=sql_text)
    duration = round(time.monotonic() - t0, 3)
    logger.info("Completed %s in %.3fs", script_rel_path, duration)
    return {
        "script": script_rel_path,
        "duration_sec": duration,
        "status": "SUCCESS",
    }


def get_hive_table_counts(hive_params: dict[str, Any], database: str) -> dict[str, int]:
    """Return {table: row_count} by querying each table sequentially."""
    hive_user = hive_params.get("user", "hive")
    seq_sql = " ".join(
        f"SELECT '{t}', COUNT(*) FROM {database}.{t};" for t in TABLES
    )
    cmd = (
        f"{BEELINE_BIN} -u '{BEELINE_URL}' -n '{hive_user}' "
        "--silent=true --showHeader=false --outputformat=csv2 "
        f"-e \"{seq_sql}\""
    )
    output = run_hive_container_command(hive_params, cmd, timeout=900)
    counts: dict[str, int] = {}
    for line in output.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) == 2 and parts[0] in TABLES and parts[1].isdigit():
            counts[parts[0]] = int(parts[1])
    if len(counts) != len(TABLES):
        raise RuntimeError(
            f"Could not parse all 5 counts for Hive database '{database}'. "
            f"Parsed={counts}. Raw output:\n{output}"
        )
    return counts


def _get_pg_table_counts(pg_params: dict[str, Any]) -> dict[str, int]:
    counts: dict[str, int] = {}
    with psycopg2.connect(**pg_params) as conn:
        with conn.cursor() as cur:
            for t in TABLES:
                cur.execute(f"SELECT COUNT(*) FROM {t};")
                counts[t] = int(cur.fetchone()[0])
    return counts


def _get_hdfs_landing_counts(hdfs_client: WebHDFSClient) -> dict[str, int]:
    counts: dict[str, int] = {}
    for t in TABLES:
        landing_dir = f"{LANDING_ROOT}/{t}"
        entries = hdfs_client.list_status(landing_dir)
        files = [e["pathSuffix"] for e in entries if e["type"] == "FILE"]
        total = 0
        for fname in files:
            total += hdfs_client.count_lines(f"{landing_dir}/{fname}")
        counts[t] = total
    return counts


def verify_bronze_reconciliation(
    pg_params: dict[str, Any],
    hdfs_client: WebHDFSClient,
    ssh_params: dict[str, Any],
    run_id: str,
    log_dir: Path,
) -> dict[str, Any]:
    """Reconcile row counts across PostgreSQL, HDFS, shopstream_src, and shopstream_bronze."""
    t0 = time.monotonic()
    pg_counts = _get_pg_table_counts(pg_params)
    hdfs_counts = _get_hdfs_landing_counts(hdfs_client)
    src_counts = get_hive_table_counts(ssh_params, "shopstream_src")
    bronze_counts = get_hive_table_counts(ssh_params, "shopstream_bronze")

    reconciliation: dict[str, dict[str, int]] = {}
    mismatches: list[str] = []

    for t in TABLES:
        pg = pg_counts[t]
        hdfs = hdfs_counts[t]
        src = src_counts[t]
        bronze = bronze_counts[t]
        reconciliation[t] = {
            "postgres": pg,
            "hdfs": hdfs,
            "shopstream_src": src,
            "shopstream_bronze": bronze,
        }
        if not (pg == hdfs == src == bronze):
            mismatches.append(
                f"{t}: postgres={pg}, hdfs={hdfs}, shopstream_src={src}, shopstream_bronze={bronze}"
            )

    result = {
        "run_id": run_id,
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_sec": round(time.monotonic() - t0, 3),
        "status": "FAIL" if mismatches else "PASS",
        "reconciliation": reconciliation,
        "mismatches": mismatches,
    }

    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"phase3_bronze_recon_{_sanitize_run_id(run_id)}.json"
    log_file.write_text(json.dumps(result, indent=2), encoding="utf-8")
    logger.info("Saved Phase 3 Bronze reconciliation report to %s", log_file)

    if mismatches:
        raise ValueError(
            "Phase 3 Bronze reconciliation FAILED:\n" + "\n".join(mismatches)
        )

    logger.info("Phase 3 Bronze reconciliation PASSED: %s", reconciliation)
    return result


def get_hive_silver_stats(hive_params: dict[str, Any]) -> dict[str, dict[str, int]]:
    """Return {table: {rows, distinct_pks}} for all 5 shopstream_silver tables."""
    hive_user = hive_params.get("user", "hive")
    seq_sql = " ".join(
        f"SELECT '{spec['table']}', COUNT(*), COUNT(DISTINCT {spec['pk']}) "
        f"FROM shopstream_silver.{spec['table']};"
        for spec in TABLE_SPECS
    )
    cmd = (
        f"{BEELINE_BIN} -u '{BEELINE_URL}' -n '{hive_user}' "
        "--silent=true --showHeader=false --outputformat=csv2 "
        f"-e \"{seq_sql}\""
    )
    output = run_hive_container_command(hive_params, cmd, timeout=900)
    stats: dict[str, dict[str, int]] = {}
    for line in output.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if (
            len(parts) == 3
            and parts[0] in TABLES
            and parts[1].isdigit()
            and parts[2].isdigit()
        ):
            stats[parts[0]] = {
                "rows": int(parts[1]),
                "distinct_pks": int(parts[2]),
            }
    if len(stats) != len(TABLES):
        raise RuntimeError(
            f"Could not parse Silver stats for all 5 tables. Parsed={stats}. Raw:\n{output}"
        )
    return stats


def get_hive_table_schemas(
    hive_params: dict[str, Any],
    database: str,
) -> dict[str, list[dict[str, str]]]:
    """Return column names and types for all 5 tables using DESCRIBE (metadata-only)."""
    hive_user = hive_params.get("user", "hive")
    schemas: dict[str, list[dict[str, str]]] = {}
    for t in TABLES:
        cmd = (
            f"{BEELINE_BIN} -u '{BEELINE_URL}' -n '{hive_user}' "
            "--silent=true --showHeader=false --outputformat=csv2 "
            f"-e \"DESCRIBE {database}.{t};\""
        )
        output = run_hive_container_command(hive_params, cmd, timeout=120)
        cols: list[dict[str, str]] = []
        for line in output.splitlines():
            parts = [p.strip() for p in line.split(",")]
            if len(parts) >= 2 and parts[0] and not parts[0].startswith("#"):
                cols.append({"column": parts[0], "type": parts[1]})
        schemas[t] = cols
    return schemas


def verify_silver_reconciliation(
    ssh_params: dict[str, Any],
    run_id: str,
    log_dir: Path,
) -> dict[str, Any]:
    """Verify Phase 4 Silver layer: Bronze vs Silver counts, 0 duplicate keys, column types."""
    t0 = time.monotonic()
    bronze_counts = get_hive_table_counts(ssh_params, "shopstream_bronze")
    silver_stats = get_hive_silver_stats(ssh_params)
    silver_schemas = get_hive_table_schemas(ssh_params, "shopstream_silver")

    reconciliation: dict[str, dict[str, Any]] = {}
    failures: list[str] = []

    for t in TABLES:
        bronze_rows = bronze_counts[t]
        silver_rows = silver_stats[t]["rows"]
        distinct_pks = silver_stats[t]["distinct_pks"]
        duplicate_keys = silver_rows - distinct_pks
        rejected_rows = bronze_rows - silver_rows

        reconciliation[t] = {
            "bronze_rows": bronze_rows,
            "silver_rows": silver_rows,
            "distinct_pks": distinct_pks,
            "duplicate_keys": duplicate_keys,
            "rejected_rows": rejected_rows,
            "columns": silver_schemas[t],
        }

        if duplicate_keys != 0:
            failures.append(f"{t}: found {duplicate_keys} duplicate keys in shopstream_silver")
        if bronze_rows != silver_rows:
            failures.append(
                f"{t}: Bronze={bronze_rows} != Silver={silver_rows} (rejected={rejected_rows})"
            )

    result = {
        "run_id": run_id,
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_sec": round(time.monotonic() - t0, 3),
        "status": "FAIL" if failures else "PASS",
        "reconciliation": reconciliation,
        "failures": failures,
    }

    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"phase4_silver_recon_{_sanitize_run_id(run_id)}.json"
    log_file.write_text(json.dumps(result, indent=2), encoding="utf-8")
    logger.info("Saved Phase 4 Silver reconciliation report to %s", log_file)

    if failures:
        raise ValueError("Phase 4 Silver reconciliation FAILED:\n" + "\n".join(failures))

    logger.info("Phase 4 Silver reconciliation PASSED.")
    return result


def _get_pg_gold_reference(pg_params: dict[str, Any]) -> dict[str, Any]:
    """Compute source-side expected Gold metrics directly from PostgreSQL."""
    sql = """
        SELECT
            COUNT(DISTINCT o.order_id) AS completed_paid_orders,
            COUNT(oi.order_item_id) AS expected_fact_rows,
            COALESCE(SUM(oi.net_amount), 0)::numeric(20,2)::text AS expected_net_revenue
        FROM order_items oi
        JOIN orders o ON oi.order_id = o.order_id
        JOIN (SELECT DISTINCT order_id FROM payments WHERE payment_status = 'PAID') p
          ON o.order_id = p.order_id
        WHERE o.order_status = 'COMPLETED';
    """
    with psycopg2.connect(**pg_params) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
    return {
        "completed_paid_orders": int(row[0]),
        "fact_sales_rows": int(row[1]),
        "net_revenue": str(row[2]),
    }


def verify_gold_reconciliation(
    pg_params: dict[str, Any],
    hive_params: dict[str, Any],
    run_id: str,
    log_dir: Path,
) -> dict[str, Any]:
    """Verify Phase 5 Gold layer: dimensions, fact_sales counts/revenue, 0 orphans/dupes/invalid orders."""
    t0 = time.monotonic()
    pg_ref = _get_pg_gold_reference(pg_params)
    hive_user = hive_params.get("user", "hive")

    checks_sql = " ".join(
        [
            "SELECT 'dim_customer_rows', CAST(COUNT(*) AS STRING) FROM shopstream_gold.dim_customer;",
            "SELECT 'dim_product_rows', CAST(COUNT(*) AS STRING) FROM shopstream_gold.dim_product;",
            "SELECT 'dim_date_rows', CAST(COUNT(*) AS STRING) FROM shopstream_gold.dim_date;",
            "SELECT 'fact_sales_rows', CAST(COUNT(*) AS STRING) FROM shopstream_gold.fact_sales;",
            "SELECT 'fact_distinct_items', CAST(COUNT(DISTINCT order_item_id) AS STRING) FROM shopstream_gold.fact_sales;",
            "SELECT 'fact_distinct_orders', CAST(COUNT(DISTINCT order_id) AS STRING) FROM shopstream_gold.fact_sales;",
            "SELECT 'fact_net_revenue', CAST(CAST(SUM(net_amount) AS DECIMAL(20,2)) AS STRING) FROM shopstream_gold.fact_sales;",
            (
                "SELECT 'orphan_customers', CAST(COUNT(*) AS STRING) FROM shopstream_gold.fact_sales f "
                "LEFT JOIN shopstream_gold.dim_customer c ON f.customer_key = c.customer_key "
                "WHERE c.customer_key IS NULL;"
            ),
            (
                "SELECT 'orphan_products', CAST(COUNT(*) AS STRING) FROM shopstream_gold.fact_sales f "
                "LEFT JOIN shopstream_gold.dim_product p ON f.product_key = p.product_key "
                "WHERE p.product_key IS NULL;"
            ),
            (
                "SELECT 'orphan_dates', CAST(COUNT(*) AS STRING) FROM shopstream_gold.fact_sales f "
                "LEFT JOIN shopstream_gold.dim_date d ON f.date_key = d.date_key "
                "WHERE d.date_key IS NULL;"
            ),
            (
                "SELECT 'invalid_order_status', CAST(COUNT(*) AS STRING) FROM shopstream_gold.fact_sales f "
                "JOIN shopstream_silver.orders o ON f.order_id = o.order_id "
                "WHERE o.order_status <> 'COMPLETED';"
            ),
            (
                "SELECT 'unpaid_orders', CAST(COUNT(*) AS STRING) FROM shopstream_gold.fact_sales f "
                "LEFT JOIN (SELECT DISTINCT order_id FROM shopstream_silver.payments WHERE payment_status = 'PAID') p "
                "ON f.order_id = p.order_id WHERE p.order_id IS NULL;"
            ),
        ]
    )

    cmd = (
        f"{BEELINE_BIN} -u '{BEELINE_URL}' -n '{hive_user}' "
        "--silent=true --showHeader=false --outputformat=csv2 "
        f"-e \"{checks_sql}\""
    )
    output = run_hive_container_command(hive_params, cmd, timeout=900)

    expected_keys = {
        "dim_customer_rows",
        "dim_product_rows",
        "dim_date_rows",
        "fact_sales_rows",
        "fact_distinct_items",
        "fact_distinct_orders",
        "fact_net_revenue",
        "orphan_customers",
        "orphan_products",
        "orphan_dates",
        "invalid_order_status",
        "unpaid_orders",
    }
    metrics: dict[str, Any] = {}
    for line in output.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) == 2 and parts[0] in expected_keys:
            metrics[parts[0]] = parts[1] if parts[0] == "fact_net_revenue" else int(parts[1])

    missing = expected_keys - set(metrics.keys())
    if missing:
        raise RuntimeError(f"Could not parse all Gold metrics. Missing={missing}. Raw:\n{output}")

    duplicate_items = metrics["fact_sales_rows"] - metrics["fact_distinct_items"]
    metrics["duplicate_order_items"] = duplicate_items

    failures: list[str] = []
    if metrics["fact_sales_rows"] != pg_ref["fact_sales_rows"]:
        failures.append(
            f"fact_sales_rows mismatch: Hive={metrics['fact_sales_rows']} != PG={pg_ref['fact_sales_rows']}"
        )
    if metrics["fact_distinct_orders"] != pg_ref["completed_paid_orders"]:
        failures.append(
            f"completed_paid_orders mismatch: Hive={metrics['fact_distinct_orders']} != PG={pg_ref['completed_paid_orders']}"
        )
    if metrics["fact_net_revenue"] != pg_ref["net_revenue"]:
        failures.append(
            f"fact_net_revenue mismatch: Hive={metrics['fact_net_revenue']} != PG={pg_ref['net_revenue']}"
        )
    for zero_check in (
        "duplicate_order_items",
        "orphan_customers",
        "orphan_products",
        "orphan_dates",
        "invalid_order_status",
        "unpaid_orders",
    ):
        if metrics[zero_check] != 0:
            failures.append(f"{zero_check} expected 0, got {metrics[zero_check]}")

    result = {
        "run_id": run_id,
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_sec": round(time.monotonic() - t0, 3),
        "status": "FAIL" if failures else "PASS",
        "postgres_reference": pg_ref,
        "hive_gold_metrics": metrics,
        "failures": failures,
    }

    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"phase5_gold_recon_{_sanitize_run_id(run_id)}.json"
    log_file.write_text(json.dumps(result, indent=2), encoding="utf-8")
    logger.info("Saved Phase 5 Gold reconciliation report to %s", log_file)

    if failures:
        raise ValueError("Phase 5 Gold reconciliation FAILED:\n" + "\n".join(failures))

    logger.info("Phase 5 Gold reconciliation PASSED: %s", metrics)
    return result


def run_quality_checks_sql(
    hive_params: dict[str, Any],
    run_id: str,
    log_dir: Path,
    script_rel_path: str = "validation/quality_checks.sql",
) -> dict[str, Any]:
    """Execute validation/quality_checks.sql in Hive and save full output as evidence."""
    t0 = time.monotonic()
    local_sql = CAPSTONE_ROOT / script_rel_path
    if not local_sql.exists():
        raise FileNotFoundError(f"Quality checks SQL not found: {local_sql}")
    sql_text = local_sql.read_text(encoding="utf-8").replace("\r\n", "\n") + "\n"
    hive_user = hive_params.get("user", "hive")
    cmd = f"{BEELINE_BIN} -u '{BEELINE_URL}' -n '{hive_user}'"
    output = run_hive_container_command(hive_params, cmd, timeout=900, stdin_text=sql_text)

    log_dir.mkdir(parents=True, exist_ok=True)
    out_file = log_dir / f"phase6_quality_checks_{_sanitize_run_id(run_id)}.txt"
    out_file.write_text(output, encoding="utf-8")
    duration = round(time.monotonic() - t0, 3)
    logger.info("Saved validation/quality_checks.sql output to %s (%.3fs)", out_file, duration)
    return {
        "script": script_rel_path,
        "output_file": str(out_file),
        "duration_sec": duration,
        "status": "SUCCESS",
    }


def verify_marts_reconciliation(
    hive_params: dict[str, Any],
    run_id: str,
    log_dir: Path,
) -> dict[str, Any]:
    """Enforce Phase 6 mart checks: revenue == fact, distinct orders at grain, financial consistency."""
    t0 = time.monotonic()
    hive_user = hive_params.get("user", "hive")

    checks_sql = " ".join(
        [
            "SELECT 'daily_sales_rows', CAST(COUNT(*) AS STRING) FROM shopstream_mart.daily_sales;",
            "SELECT 'monthly_category_sales_rows', CAST(COUNT(*) AS STRING) FROM shopstream_mart.monthly_category_sales;",
            "SELECT 'customer_summary_rows', CAST(COUNT(*) AS STRING) FROM shopstream_mart.customer_summary;",
            "SELECT 'fact_net_revenue', CAST(CAST(SUM(net_amount) AS DECIMAL(20,2)) AS STRING) FROM shopstream_gold.fact_sales;",
            "SELECT 'daily_sales_revenue', CAST(CAST(SUM(net_revenue) AS DECIMAL(20,2)) AS STRING) FROM shopstream_mart.daily_sales;",
            "SELECT 'monthly_category_revenue', CAST(CAST(SUM(net_revenue) AS DECIMAL(20,2)) AS STRING) FROM shopstream_mart.monthly_category_sales;",
            "SELECT 'customer_summary_revenue', CAST(CAST(SUM(lifetime_value) AS DECIMAL(20,2)) AS STRING) FROM shopstream_mart.customer_summary;",
            (
                "SELECT 'daily_orders_diff', CAST((f.orders - m.orders) AS STRING) FROM "
                "(SELECT COUNT(*) AS orders FROM (SELECT DISTINCT date_key, order_id FROM shopstream_gold.fact_sales) x) f "
                "CROSS JOIN (SELECT SUM(orders_count) AS orders FROM shopstream_mart.daily_sales) m;"
            ),
            (
                "SELECT 'monthly_category_orders_diff', CAST((f.orders - m.orders) AS STRING) FROM "
                "(SELECT COUNT(*) AS orders FROM "
                "(SELECT DISTINCT substr(CAST(s.date_key AS STRING),1,6) AS sale_month, p.category AS category, s.order_id AS order_id "
                "FROM shopstream_gold.fact_sales s JOIN shopstream_gold.dim_product p ON s.product_key=p.product_key) x) f "
                "CROSS JOIN (SELECT SUM(orders_count) AS orders FROM shopstream_mart.monthly_category_sales) m;"
            ),
            (
                "SELECT 'customer_orders_diff', CAST((f.orders - m.orders) AS STRING) FROM "
                "(SELECT COUNT(*) AS orders FROM (SELECT DISTINCT customer_key, order_id FROM shopstream_gold.fact_sales) x) f "
                "CROSS JOIN (SELECT SUM(orders_count) AS orders FROM shopstream_mart.customer_summary) m;"
            ),
            (
                "SELECT 'wrong_amount_rows', CAST(COUNT(*) AS STRING) FROM shopstream_gold.fact_sales f "
                "JOIN shopstream_silver.order_items i ON f.order_item_id=i.order_item_id "
                "WHERE ABS(CAST(i.quantity*i.unit_price*(100-i.discount_pct)/100 - f.net_amount AS DOUBLE)) > 0.01;"
            ),
        ]
    )

    cmd = (
        f"{BEELINE_BIN} -u '{BEELINE_URL}' -n '{hive_user}' "
        "--silent=true --showHeader=false --outputformat=csv2 "
        f"-e \"{checks_sql}\""
    )
    output = run_hive_container_command(hive_params, cmd, timeout=900)

    revenue_keys = {
        "fact_net_revenue",
        "daily_sales_revenue",
        "monthly_category_revenue",
        "customer_summary_revenue",
    }
    int_keys = {
        "daily_sales_rows",
        "monthly_category_sales_rows",
        "customer_summary_rows",
        "daily_orders_diff",
        "monthly_category_orders_diff",
        "customer_orders_diff",
        "wrong_amount_rows",
    }
    all_keys = revenue_keys | int_keys

    metrics: dict[str, Any] = {}
    for line in output.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) == 2 and parts[0] in all_keys:
            metrics[parts[0]] = parts[1] if parts[0] in revenue_keys else int(parts[1])

    missing = all_keys - set(metrics.keys())
    if missing:
        raise RuntimeError(f"Could not parse all Mart metrics. Missing={missing}. Raw:\n{output}")

    failures: list[str] = []
    fact_rev = metrics["fact_net_revenue"]
    for rev_key in ("daily_sales_revenue", "monthly_category_revenue", "customer_summary_revenue"):
        if metrics[rev_key] != fact_rev:
            failures.append(f"{rev_key}={metrics[rev_key]} != fact_net_revenue={fact_rev}")

    for row_key in ("daily_sales_rows", "monthly_category_sales_rows", "customer_summary_rows"):
        if metrics[row_key] <= 0:
            failures.append(f"{row_key} must be > 0, got {metrics[row_key]}")

    for zero_key in (
        "daily_orders_diff",
        "monthly_category_orders_diff",
        "customer_orders_diff",
        "wrong_amount_rows",
    ):
        if metrics[zero_key] != 0:
            failures.append(f"{zero_key} expected 0, got {metrics[zero_key]}")

    result = {
        "run_id": run_id,
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_sec": round(time.monotonic() - t0, 3),
        "status": "FAIL" if failures else "PASS",
        "mart_metrics": metrics,
        "failures": failures,
    }

    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"phase6_marts_recon_{_sanitize_run_id(run_id)}.json"
    log_file.write_text(json.dumps(result, indent=2), encoding="utf-8")
    logger.info("Saved Phase 6 Marts reconciliation report to %s", log_file)

    if failures:
        raise ValueError("Phase 6 Marts reconciliation FAILED:\n" + "\n".join(failures))

    logger.info("Phase 6 Marts reconciliation PASSED: %s", metrics)
    return result
