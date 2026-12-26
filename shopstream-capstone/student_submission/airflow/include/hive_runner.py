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

REMOTE_CAPSTONE_DIR = "/home/cloudera/shopstream-capstone"
BEELINE_URL = "jdbc:hive2://localhost:10000/default"
TABLES = [spec["table"] for spec in TABLE_SPECS]


def _sanitize_run_id(run_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id).strip("_")


def run_ssh_command(ssh_params: dict[str, Any], command: str, timeout: int = 600) -> str:
    """Execute a command on Cloudera QuickStart VM via OpenSSH (supports legacy ssh-rsa)."""
    fd, askpass_path = tempfile.mkstemp(prefix="shopstream_askpass_", suffix=".sh")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write("#!/bin/sh\nprintf '%s\\n' \"$SHOPSTREAM_SSH_PASS\"\n")
        os.chmod(askpass_path, stat.S_IRWXU)

        env = os.environ.copy()
        env["SSH_ASKPASS"] = askpass_path
        env["SSH_ASKPASS_REQUIRE"] = "force"
        env["DISPLAY"] = ":0"
        env["SHOPSTREAM_SSH_PASS"] = str(ssh_params["password"])

        ssh_cmd = [
            "ssh",
            "-o", "HostKeyAlgorithms=+ssh-rsa",
            "-o", "PubkeyAcceptedAlgorithms=+ssh-rsa",
            "-o", "StrictHostKeyChecking=no",
            "-o", "UserKnownHostsFile=/dev/null",
            "-o", "PreferredAuthentications=password",
            "-o", "PubkeyAuthentication=no",
            "-o", "ConnectTimeout=30",
            "-p", str(int(ssh_params["port"])),
            f"{ssh_params['user']}@{ssh_params['host']}",
            command,
        ]
        proc = subprocess.run(
            ssh_cmd,
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"SSH command failed (exit={proc.returncode}): {command}\n"
                f"STDERR:\n{proc.stderr}\nSTDOUT:\n{proc.stdout}"
            )
        return proc.stdout
    finally:
        try:
            os.unlink(askpass_path)
        except OSError:
            pass


def run_hive_script(ssh_params: dict[str, Any], script_rel_path: str) -> dict[str, Any]:
    """Run a Hive SQL file under ~/shopstream-capstone via Beeline."""
    t0 = time.monotonic()
    remote_sql = f"{REMOTE_CAPSTONE_DIR}/{script_rel_path}"
    cmd = f"beeline -u '{BEELINE_URL}' -n cloudera -f '{remote_sql}'"
    logger.info("Executing Hive script on Cloudera: %s", remote_sql)
    run_ssh_command(ssh_params, cmd, timeout=900)
    duration = round(time.monotonic() - t0, 3)
    logger.info("Completed %s in %.3fs", script_rel_path, duration)
    return {
        "script": script_rel_path,
        "duration_sec": duration,
        "status": "SUCCESS",
    }


def get_hive_table_counts(ssh_params: dict[str, Any], database: str) -> dict[str, int]:
    """Return {table: row_count} by querying each table sequentially (avoids YARN multi-stage deadlock)."""
    seq_sql = " ".join(
        f"SELECT '{t}', COUNT(*) FROM {database}.{t};" for t in TABLES
    )
    cmd = (
        f"beeline -u '{BEELINE_URL}' -n cloudera "
        "--silent=true --showHeader=false --outputformat=csv2 "
        f"-e \"{seq_sql}\""
    )
    output = run_ssh_command(ssh_params, cmd, timeout=900)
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


def get_hive_silver_stats(ssh_params: dict[str, Any]) -> dict[str, dict[str, int]]:
    """Return {table: {rows, distinct_pks}} for all 5 shopstream_silver tables."""
    seq_sql = " ".join(
        f"SELECT '{spec['table']}', COUNT(*), COUNT(DISTINCT {spec['pk']}) "
        f"FROM shopstream_silver.{spec['table']};"
        for spec in TABLE_SPECS
    )
    cmd = (
        f"beeline -u '{BEELINE_URL}' -n cloudera "
        "--silent=true --showHeader=false --outputformat=csv2 "
        f"-e \"{seq_sql}\""
    )
    output = run_ssh_command(ssh_params, cmd, timeout=900)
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
    ssh_params: dict[str, Any],
    database: str,
) -> dict[str, list[dict[str, str]]]:
    """Return column names and types for all 5 tables using DESCRIBE (metadata-only)."""
    schemas: dict[str, list[dict[str, str]]] = {}
    for t in TABLES:
        cmd = (
            f"beeline -u '{BEELINE_URL}' -n cloudera "
            "--silent=true --showHeader=false --outputformat=csv2 "
            f"-e \"DESCRIBE {database}.{t};\""
        )
        output = run_ssh_command(ssh_params, cmd, timeout=120)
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
