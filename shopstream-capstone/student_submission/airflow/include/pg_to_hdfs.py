"""PostgreSQL-to-HDFS consistent snapshot extractor for ShopStream Capstone.

Implements the Section 3.1 HDFS extract contract:
- Single PostgreSQL REPEATABLE READ READ ONLY transaction across all 5 tables.
- Headerless, comma-delimited UTF-8 CSV in exact column order.
- Safe staging -> row-count verification -> atomic replace of /shopstream/landing/<table>.
- Structured JSON audit logging (run_id, per-table counts, duration, status).
"""

from __future__ import annotations

import io
import json
import logging
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg2
import requests

logger = logging.getLogger(__name__)

# Exact table order, primary key for deterministic output, and contract column order
# matching schemas/01_source_tables.sql and PDF Section 3.1.
TABLE_SPECS: list[dict[str, Any]] = [
    {
        "table": "customers",
        "pk": "customer_id",
        "columns": ["customer_id", "customer_name", "email", "city", "created_date"],
    },
    {
        "table": "products",
        "pk": "product_id",
        "columns": ["product_id", "product_name", "category", "list_price", "product_status"],
    },
    {
        "table": "orders",
        "pk": "order_id",
        "columns": ["order_id", "customer_id", "order_date", "order_status"],
    },
    {
        "table": "order_items",
        "pk": "order_item_id",
        "columns": [
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "discount_pct",
            "net_amount",
        ],
    },
    {
        "table": "payments",
        "pk": "payment_id",
        "columns": ["payment_id", "order_id", "amount", "payment_date", "payment_status"],
    },
]

LANDING_ROOT = "/shopstream/landing"
STAGING_ROOT = "/shopstream/staging"


def sanitize_run_id(run_id: str) -> str:
    """Convert an Airflow run_id into a filesystem- and HDFS-safe token."""
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id).strip("_")


class WebHDFSClient:
    """Lightweight Hadoop 2.6 WebHDFS REST client using requests."""

    def __init__(self, host: str, port: int, user: str, timeout: int = 120) -> None:
        self.base_url = f"http://{host}:{port}/webhdfs/v1"
        self.user = user
        self.timeout = timeout

    def _url(self, hdfs_path: str) -> str:
        clean = hdfs_path if hdfs_path.startswith("/") else f"/{hdfs_path}"
        return f"{self.base_url}{clean}"

    def mkdirs(self, hdfs_path: str) -> None:
        resp = requests.put(
            self._url(hdfs_path),
            params={"op": "MKDIRS", "user.name": self.user},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        if not resp.json().get("boolean", False):
            raise RuntimeError(f"WebHDFS MKDIRS returned false for {hdfs_path}: {resp.text}")

    def delete(self, hdfs_path: str, recursive: bool = True) -> None:
        resp = requests.delete(
            self._url(hdfs_path),
            params={
                "op": "DELETE",
                "recursive": str(recursive).lower(),
                "user.name": self.user,
            },
            timeout=self.timeout,
        )
        resp.raise_for_status()

    def rename(self, src_path: str, dst_path: str) -> None:
        resp = requests.put(
            self._url(src_path),
            params={
                "op": "RENAME",
                "destination": dst_path,
                "user.name": self.user,
            },
            timeout=self.timeout,
        )
        resp.raise_for_status()
        if not resp.json().get("boolean", False):
            raise RuntimeError(
                f"WebHDFS RENAME failed ({src_path} -> {dst_path}): {resp.text}"
            )

    def write_bytes(self, hdfs_path: str, data: bytes, overwrite: bool = True) -> None:
        """Two-step WebHDFS CREATE: NameNode returns 307 redirect to DataNode."""
        init_resp = requests.put(
            self._url(hdfs_path),
            params={
                "op": "CREATE",
                "overwrite": str(overwrite).lower(),
                "user.name": self.user,
            },
            allow_redirects=False,
            timeout=self.timeout,
        )
        if init_resp.status_code not in (307, 201):
            raise RuntimeError(
                f"WebHDFS CREATE init failed for {hdfs_path} "
                f"(HTTP {init_resp.status_code}): {init_resp.text}"
            )
        if init_resp.status_code == 307:
            upload_url = init_resp.headers["Location"]
            put_resp = requests.put(
                upload_url,
                data=data,
                headers={
                    "Content-Type": "application/octet-stream",
                    "Connection": "close",
                },
                timeout=self.timeout,
            )
            if put_resp.status_code not in (200, 201):
                raise RuntimeError(
                    f"WebHDFS DataNode upload failed for {hdfs_path} "
                    f"(HTTP {put_resp.status_code}): {put_resp.text}"
                )

    def list_status(self, hdfs_path: str) -> list[dict[str, Any]]:
        resp = requests.get(
            self._url(hdfs_path),
            params={"op": "LISTSTATUS", "user.name": self.user},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        return resp.json()["FileStatuses"]["FileStatus"]

    def count_lines(self, hdfs_path: str) -> int:
        resp = requests.get(
            self._url(hdfs_path),
            params={"op": "OPEN", "user.name": self.user},
            allow_redirects=True,
            timeout=self.timeout,
        )
        resp.raise_for_status()
        text = resp.content.decode("utf-8")
        return sum(1 for line in text.splitlines() if line.strip())


class DockerHDFSClient:
    """HDFS client that executes `hdfs dfs` inside the Hadoop client Docker container."""

    def __init__(
        self,
        container: str = "bigdata-learning-cluster-client-1",
        timeout: int = 300,
    ) -> None:
        self.container = container
        self.timeout = timeout

    def _run(
        self,
        hdfs_args: list[str],
        input_bytes: bytes | None = None,
        check: bool = True,
    ) -> subprocess.CompletedProcess[bytes]:
        cmd = ["docker", "exec"]
        if input_bytes is not None:
            cmd.append("-i")
        cmd.extend([self.container, "hdfs", "dfs", *hdfs_args])
        proc = subprocess.run(
            cmd,
            input=input_bytes,
            capture_output=True,
            timeout=self.timeout,
            check=False,
        )
        if check and proc.returncode != 0:
            raise RuntimeError(
                f"HDFS command failed (exit={proc.returncode}): {' '.join(cmd)}\n"
                f"STDERR:\n{proc.stderr.decode('utf-8', errors='replace')}\n"
                f"STDOUT:\n{proc.stdout.decode('utf-8', errors='replace')}"
            )
        return proc

    def mkdirs(self, hdfs_path: str) -> None:
        self._run(["-mkdir", "-p", hdfs_path])

    def delete(self, hdfs_path: str, recursive: bool = True) -> None:
        flags = ["-rm", "-r", "-f", "-skipTrash"] if recursive else ["-rm", "-f", "-skipTrash"]
        self._run([*flags, hdfs_path], check=False)

    def rename(self, src_path: str, dst_path: str) -> None:
        self._run(["-mv", src_path, dst_path])

    def write_bytes(self, hdfs_path: str, data: bytes, overwrite: bool = True) -> None:
        flags = ["-put", "-f", "-", hdfs_path] if overwrite else ["-put", "-", hdfs_path]
        self._run(flags, input_bytes=data)

    def list_status(self, hdfs_path: str) -> list[dict[str, Any]]:
        proc = self._run(["-ls", hdfs_path])
        entries: list[dict[str, Any]] = []
        for line in proc.stdout.decode("utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line or line.startswith("Found "):
                continue
            parts = line.split()
            if len(parts) < 8:
                continue
            perms = parts[0]
            full_path = parts[-1]
            entries.append(
                {
                    "type": "DIRECTORY" if perms.startswith("d") else "FILE",
                    "pathSuffix": full_path.rsplit("/", 1)[-1],
                }
            )
        return entries

    def count_lines(self, hdfs_path: str) -> int:
        proc = self._run(["-cat", hdfs_path])
        text = proc.stdout.decode("utf-8")
        return sum(1 for line in text.splitlines() if line.strip())


def validate_postgres_source(pg_params: dict[str, Any]) -> dict[str, int]:
    """Validate PostgreSQL source tables are populated and have zero key/financial violations."""
    t0 = time.monotonic()
    counts: dict[str, int] = {}
    with psycopg2.connect(**pg_params) as conn:
        with conn.cursor() as cur:
            for spec in TABLE_SPECS:
                table = spec["table"]
                cur.execute(f"SELECT COUNT(*) FROM {table};")
                cnt = int(cur.fetchone()[0])
                if cnt <= 0:
                    raise ValueError(f"Source table '{table}' is empty ({cnt} rows).")
                counts[table] = cnt

            # Integrity guard matching postgres/04_validate_source.sql
            integrity_checks = {
                "orphan_orders": (
                    "SELECT COUNT(*) FROM orders o "
                    "LEFT JOIN customers c ON o.customer_id = c.customer_id "
                    "WHERE c.customer_id IS NULL;"
                ),
                "orphan_order_items": (
                    "SELECT COUNT(*) FROM order_items oi "
                    "LEFT JOIN orders o ON oi.order_id = o.order_id "
                    "WHERE o.order_id IS NULL;"
                ),
                "orphan_payments": (
                    "SELECT COUNT(*) FROM payments p "
                    "LEFT JOIN orders o ON p.order_id = o.order_id "
                    "WHERE o.order_id IS NULL;"
                ),
                "negative_net_amount": (
                    "SELECT COUNT(*) FROM order_items WHERE net_amount < 0;"
                ),
            }
            for check_name, sql in integrity_checks.items():
                cur.execute(sql)
                violations = int(cur.fetchone()[0])
                if violations != 0:
                    raise ValueError(
                        f"PostgreSQL source check '{check_name}' failed: {violations} violations."
                    )

    duration = round(time.monotonic() - t0, 3)
    logger.info("PostgreSQL source validation passed in %.3fs: %s", duration, counts)
    return counts


def extract_snapshot_to_staging(
    pg_params: dict[str, Any],
    hdfs_client: WebHDFSClient,
    run_id: str,
) -> dict[str, Any]:
    """Extract all 5 tables inside one REPEATABLE READ transaction to HDFS staging."""
    safe_run = sanitize_run_id(run_id)
    staging_run_dir = f"{STAGING_ROOT}/{safe_run}"
    t_all = time.monotonic()

    # Ensure base directories exist
    hdfs_client.mkdirs(LANDING_ROOT)
    hdfs_client.mkdirs(staging_run_dir)

    table_results: dict[str, Any] = {}

    conn = psycopg2.connect(**pg_params)
    try:
        conn.autocommit = False
        with conn.cursor() as cur:
            # Consistent point-in-time snapshot across all 5 tables
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;")

            for spec in TABLE_SPECS:
                t_tbl = time.monotonic()
                table = spec["table"]
                pk = spec["pk"]
                cols_sql = ", ".join(spec["columns"])

                cur.execute(f"SELECT COUNT(*) FROM {table};")
                pg_rows = int(cur.fetchone()[0])

                buf = io.StringIO()
                copy_sql = (
                    f"COPY (SELECT {cols_sql} FROM {table} ORDER BY {pk}) "
                    "TO STDOUT WITH (FORMAT CSV, HEADER FALSE, NULL '', ENCODING 'UTF8')"
                )
                cur.copy_expert(copy_sql, buf)
                payload = buf.getvalue().encode("utf-8")

                table_stage_dir = f"{staging_run_dir}/{table}"
                stage_file = f"{table_stage_dir}/part-00000.csv"
                hdfs_client.mkdirs(table_stage_dir)
                hdfs_client.write_bytes(stage_file, payload, overwrite=True)

                duration_sec = round(time.monotonic() - t_tbl, 3)
                table_results[table] = {
                    "pg_rows": pg_rows,
                    "bytes": len(payload),
                    "staging_path": stage_file,
                    "duration_sec": duration_sec,
                }
                logger.info(
                    "[%s] Staged %s: %d rows (%d bytes) -> %s in %.3fs",
                    run_id,
                    table,
                    pg_rows,
                    len(payload),
                    stage_file,
                    duration_sec,
                )

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return {
        "run_id": run_id,
        "safe_run_id": safe_run,
        "staging_run_dir": staging_run_dir,
        "extract_duration_sec": round(time.monotonic() - t_all, 3),
        "tables": table_results,
    }


def verify_and_publish_landing(
    hdfs_client: WebHDFSClient,
    staging_manifest: dict[str, Any],
    log_dir: Path,
) -> dict[str, Any]:
    """Verify staged HDFS row counts against PostgreSQL, then atomically replace landing dirs."""
    t_all = time.monotonic()
    run_id = staging_manifest["run_id"]
    safe_run = staging_manifest["safe_run_id"]
    staging_run_dir = staging_manifest["staging_run_dir"]
    tables = staging_manifest["tables"]

    # 1. Verify ALL 5 staged files BEFORE touching any landing directory
    for table, info in tables.items():
        staged_file = info["staging_path"]
        hdfs_rows = hdfs_client.count_lines(staged_file)
        pg_rows = info["pg_rows"]
        if hdfs_rows != pg_rows:
            raise ValueError(
                f"Row count mismatch in staging for '{table}': "
                f"PostgreSQL={pg_rows}, HDFS={hdfs_rows}. Landing directories left untouched."
            )
        info["staging_hdfs_rows"] = hdfs_rows

    # 2. Replace each /shopstream/landing/<table> with its verified staged directory
    for table, info in tables.items():
        stage_dir = f"{staging_run_dir}/{table}"
        landing_dir = f"{LANDING_ROOT}/{table}"

        hdfs_client.delete(landing_dir, recursive=True)
        hdfs_client.rename(stage_dir, landing_dir)

        # Confirm only the single part file exists and line count matches
        entries = hdfs_client.list_status(landing_dir)
        file_names = [e["pathSuffix"] for e in entries if e["type"] == "FILE"]
        if file_names != ["part-00000.csv"]:
            raise RuntimeError(
                f"Unexpected files in {landing_dir}: {file_names}"
            )
        landing_rows = hdfs_client.count_lines(f"{landing_dir}/part-00000.csv")
        if landing_rows != info["pg_rows"]:
            raise RuntimeError(
                f"Post-publish mismatch for '{table}': "
                f"PostgreSQL={info['pg_rows']}, Landing={landing_rows}"
            )
        info["landing_path"] = f"{landing_dir}/part-00000.csv"
        info["landing_hdfs_rows"] = landing_rows
        logger.info(
            "[%s] Published %s -> %s (%d rows verified)",
            run_id,
            table,
            landing_dir,
            landing_rows,
        )

    # Clean up empty staging run folder
    hdfs_client.delete(staging_run_dir, recursive=True)

    summary = {
        "run_id": run_id,
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": "SUCCESS",
        "extract_duration_sec": staging_manifest["extract_duration_sec"],
        "publish_duration_sec": round(time.monotonic() - t_all, 3),
        "tables": tables,
    }

    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"extract_{safe_run}.json"
    log_file.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logger.info("Wrote extraction audit log to %s", log_file)
    return summary

