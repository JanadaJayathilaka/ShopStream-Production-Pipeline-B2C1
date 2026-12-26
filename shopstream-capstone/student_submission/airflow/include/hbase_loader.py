"""Phase 7: Hive Mart Export, HBase 2.6.2 HFile Bulk Load, Reconciliation & Atomic Publish."""

from __future__ import annotations

from decimal import Decimal
import json
import logging
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from hive_runner import BEELINE_BIN, BEELINE_URL, run_hive_container_command
from pg_to_hdfs import DockerHDFSClient

logger = logging.getLogger(__name__)

DEFAULT_HBASE_CONTAINER = "bigdata-learning-cluster-hbase-master-1"
META_TABLE = "shopstream_meta"
EXPORT_ROOT = "/shopstream/mart_export"
HFILES_ROOT = "/shopstream/hfiles"

MART_SPECS: list[dict[str, Any]] = [
    {
        "name": "sales_daily",
        "hive_table": "shopstream_mart.daily_sales",
        "export_sql": (
            "SELECT sale_date, orders_count, units_sold, CAST(net_revenue AS DECIMAL(20,2)) "
            "FROM shopstream_mart.daily_sales ORDER BY sale_date;"
        ),
        "expected_cols": 4,
        "revenue_col_idx": 3,
        "hbase_prefix": "sales_daily",
        "hbase_cfs": ["{NAME => 'm', VERSIONS => 1, BLOOMFILTER => 'ROW'}"],
        "splits": ["2026-04-01", "2026-07-01", "2026-10-01"],
        "importtsv_columns": "HBASE_ROW_KEY,m:orders_count,m:units_sold,m:net_revenue",
        "revenue_qualifier": "m:net_revenue",
        "field_qualifiers": ["m:orders_count", "m:units_sold", "m:net_revenue"],
    },
    {
        "name": "customer_summary",
        "hive_table": "shopstream_mart.customer_summary",
        "export_sql": (
            "SELECT customer_id, customer_name, orders_count, units_purchased, "
            "CAST(lifetime_value AS DECIMAL(20,2)) "
            "FROM shopstream_mart.customer_summary ORDER BY customer_id;"
        ),
        "expected_cols": 5,
        "revenue_col_idx": 4,
        "hbase_prefix": "customer_summary",
        "hbase_cfs": [
            "{NAME => 'p', VERSIONS => 1, BLOOMFILTER => 'ROW'}",
            "{NAME => 'm', VERSIONS => 1, BLOOMFILTER => 'ROW'}",
        ],
        "splits": ["C00100", "C00200"],
        "importtsv_columns": "HBASE_ROW_KEY,p:customer_name,m:orders_count,m:units_purchased,m:lifetime_value",
        "revenue_qualifier": "m:lifetime_value",
        "field_qualifiers": ["p:customer_name", "m:orders_count", "m:units_purchased", "m:lifetime_value"],
    },
    {
        "name": "category_monthly",
        "hive_table": "shopstream_mart.monthly_category_sales",
        "export_sql": (
            "SELECT CONCAT(sale_month, '#', category), orders_count, units_sold, "
            "CAST(net_revenue AS DECIMAL(20,2)) "
            "FROM shopstream_mart.monthly_category_sales ORDER BY sale_month, category;"
        ),
        "expected_cols": 4,
        "revenue_col_idx": 3,
        "hbase_prefix": "category_monthly",
        "hbase_cfs": ["{NAME => 'm', VERSIONS => 1, BLOOMFILTER => 'ROW'}"],
        "splits": ["2026-04", "2026-07", "2026-10"],
        "importtsv_columns": "HBASE_ROW_KEY,m:orders_count,m:units_sold,m:net_revenue",
        "revenue_qualifier": "m:net_revenue",
        "field_qualifiers": ["m:orders_count", "m:units_sold", "m:net_revenue"],
    },
]


def make_generation_id() -> str:
    return "gen_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_hbase_cmd(
    hbase_container: str,
    command: str,
    stdin_text: str | None = None,
    timeout: int = 600,
) -> str:
    docker_cmd = ["docker", "exec"]
    if stdin_text is not None:
        docker_cmd.append("-i")
    docker_cmd.extend([hbase_container, "bash", "-lc", command])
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
            f"HBase container command failed (exit={proc.returncode}): {command}\n"
            f"STDERR:\n{proc.stderr}\nSTDOUT:\n{proc.stdout}"
        )
    return proc.stdout


def export_marts_to_hdfs(
    hive_params: dict[str, Any],
    hdfs_client: DockerHDFSClient,
    generation_id: str,
    run_id: str,
) -> dict[str, Any]:
    """Export all 3 validated Hive marts as headerless TSV files to HDFS staging."""
    t_all = time.monotonic()
    hive_user = hive_params.get("user", "hive")
    export_gen_dir = f"{EXPORT_ROOT}/{generation_id}"
    hdfs_client.mkdirs(export_gen_dir)

    marts_manifest: dict[str, Any] = {}

    for spec in MART_SPECS:
        t0 = time.monotonic()
        name = spec["name"]
        expected_cols = spec["expected_cols"]
        rev_idx = spec["revenue_col_idx"]

        cmd = (
            f"{BEELINE_BIN} -u '{BEELINE_URL}' -n '{hive_user}' "
            "--silent=true --showHeader=false --outputformat=tsv2 "
            f"-e \"{spec['export_sql']}\""
        )
        raw_out = run_hive_container_command(hive_params, cmd, timeout=600)

        clean_rows: list[list[str]] = []
        total_revenue = Decimal("0.00")
        for line in raw_out.splitlines():
            line = line.strip("\r\n")
            if not line:
                continue
            parts = line.split("\t")
            if len(parts) != expected_cols:
                continue
            # Skip any accidental header or diagnostic lines
            if parts[0] in ("sale_date", "customer_id", "_c0"):
                continue
            clean_rows.append(parts)
            total_revenue += Decimal(parts[rev_idx])

        if not clean_rows:
            raise RuntimeError(
                f"Exported 0 valid rows for mart '{name}'. Raw output:\n{raw_out[:1000]}"
            )

        tsv_bytes = ("\n".join("\t".join(r) for r in clean_rows) + "\n").encode("utf-8")
        mart_dir = f"{export_gen_dir}/{name}"
        hdfs_path = f"{mart_dir}/part-00000.tsv"
        hdfs_client.mkdirs(mart_dir)
        hdfs_client.write_bytes(hdfs_path, tsv_bytes, overwrite=True)

        hdfs_lines = hdfs_client.count_lines(hdfs_path)
        if hdfs_lines != len(clean_rows):
            raise ValueError(
                f"HDFS mart export line mismatch for '{name}': "
                f"exported={len(clean_rows)}, hdfs={hdfs_lines}"
            )

        # Keep 3 sample rows (first, middle, last) for HBase cell-level verification
        sample_indices = sorted({0, len(clean_rows) // 2, len(clean_rows) - 1})
        samples = [
            {
                "row_key": clean_rows[i][0],
                "cells": dict(zip(spec["field_qualifiers"], clean_rows[i][1:])),
            }
            for i in sample_indices
        ]

        marts_manifest[name] = {
            "hive_table": spec["hive_table"],
            "hbase_table": f"{spec['hbase_prefix']}__{generation_id}",
            "hdfs_tsv_path": hdfs_path,
            "row_count": len(clean_rows),
            "total_revenue": f"{total_revenue:.2f}",
            "samples": samples,
            "duration_sec": round(time.monotonic() - t0, 3),
        }
        logger.info(
            "[%s] Exported %s: %d rows, total_revenue=%s -> %s",
            generation_id,
            name,
            len(clean_rows),
            f"{total_revenue:.2f}",
            hdfs_path,
        )

    return {
        "run_id": run_id,
        "generation_id": generation_id,
        "export_dir": export_gen_dir,
        "export_duration_sec": round(time.monotonic() - t_all, 3),
        "marts": marts_manifest,
    }


def generate_and_bulkload_hfiles(
    hdfs_client: DockerHDFSClient,
    export_manifest: dict[str, Any],
    hbase_container: str = DEFAULT_HBASE_CONTAINER,
) -> dict[str, Any]:
    """Pre-create pre-split HBase tables, build sorted HFiles with ImportTsv, and bulk load."""
    t_all = time.monotonic()
    gen_id = export_manifest["generation_id"]
    marts = export_manifest["marts"]

    # 1. Pre-create shopstream_meta (if needed) and the 3 pre-split versioned tables
    ddl_lines = [
        f"unless exists('{META_TABLE}')",
        f"  create '{META_TABLE}', {{NAME => 'meta', VERSIONS => 5}}",
        "end",
    ]
    for spec in MART_SPECS:
        tbl = marts[spec["name"]]["hbase_table"]
        cfs_str = ", ".join(spec["hbase_cfs"])
        splits_str = ", ".join(f"'{s}'" for s in spec["splits"])
        ddl_lines.extend(
            [
                f"if exists('{tbl}')",
                f"  disable '{tbl}'",
                f"  drop '{tbl}'",
                "end",
                f"create '{tbl}', {cfs_str}, SPLITS => [{splits_str}]",
            ]
        )
    ddl_lines.append("exit")
    ddl_script = "\n".join(ddl_lines) + "\n"

    logger.info("[%s] Creating pre-split HBase tables...", gen_id)
    _run_hbase_cmd(hbase_container, "hbase shell -n", stdin_text=ddl_script, timeout=300)

    # 2. Generate HFiles via ImportTsv and bulk-load via completebulkload
    bulk_results: dict[str, Any] = {}
    hfiles_gen_dir = f"{HFILES_ROOT}/{gen_id}"
    hdfs_client.delete(hfiles_gen_dir, recursive=True)
    hdfs_client.mkdirs(hfiles_gen_dir)

    for spec in MART_SPECS:
        t0 = time.monotonic()
        name = spec["name"]
        tbl = marts[name]["hbase_table"]
        tsv_path = marts[name]["hdfs_tsv_path"]
        hfile_out = f"{hfiles_gen_dir}/{name}"

        import_cmd = (
            "hbase org.apache.hadoop.hbase.mapreduce.ImportTsv "
            "-Dmapreduce.framework.name=local "
            f"-Dimporttsv.columns={spec['importtsv_columns']} "
            f"-Dimporttsv.bulk.output={hfile_out} "
            f"'{tbl}' '{tsv_path}'"
        )
        logger.info("[%s] Generating HFiles for %s -> %s", gen_id, tbl, hfile_out)
        _run_hbase_cmd(hbase_container, import_cmd, timeout=600)

        # Grant HBase RegionServer permission to move the HFiles into /hbase/data
        hdfs_client._run(["-chmod", "-R", "777", hfile_out])

        load_cmd = f"hbase completebulkload '{hfile_out}' '{tbl}'"
        logger.info("[%s] Bulk loading HFiles into %s", gen_id, tbl)
        _run_hbase_cmd(hbase_container, load_cmd, timeout=300)

        bulk_results[name] = {
            "hbase_table": tbl,
            "hfile_output_dir": hfile_out,
            "duration_sec": round(time.monotonic() - t0, 3),
            "status": "BULK_LOADED",
        }

    return {
        "generation_id": gen_id,
        "bulkload_duration_sec": round(time.monotonic() - t_all, 3),
        "tables": bulk_results,
    }


def _scan_hbase_table_via_shell(
    hbase_container: str,
    table_name: str,
) -> dict[str, dict[str, str]]:
    """Read all rows from a small serving table via HBase shell JRuby as JSON lines."""
    ruby = f"""
import org.apache.hadoop.hbase.TableName
import org.apache.hadoop.hbase.client.Scan
import org.apache.hadoop.hbase.util.Bytes
import org.apache.hadoop.hbase.CellUtil

tbl = @hbase.configuration
conn = org.apache.hadoop.hbase.client.ConnectionFactory.createConnection(tbl)
table = conn.getTable(TableName.valueOf('{table_name}'))
scanner = table.getScanner(Scan.new)
begin
  scanner.each do |res|
    rk = Bytes.toString(res.getRow)
    cells = []
    res.listCells.each do |c|
      cf = Bytes.toString(CellUtil.cloneFamily(c))
      cq = Bytes.toString(CellUtil.cloneQualifier(c))
      val = Bytes.toString(CellUtil.cloneValue(c))
      cells << "#{{cf}}:#{{cq}}=#{{val}}"
    end
    puts "ROW_DATA||#{{rk}}||#{{cells.join(';;')}}"
  end
ensure
  scanner.close
  table.close
  conn.close
end
exit
"""
    output = _run_hbase_cmd(hbase_container, "hbase shell -n", stdin_text=ruby, timeout=300)
    rows: dict[str, dict[str, str]] = {}
    for line in output.splitlines():
        if not line.startswith("ROW_DATA||"):
            continue
        _, rk, payload = line.split("||", 2)
        cell_map: dict[str, str] = {}
        for item in payload.split(";;"):
            if "=" in item:
                k, v = item.split("=", 1)
                cell_map[k] = v
        rows[rk] = cell_map
    return rows


def verify_hbase_reconciliation(
    export_manifest: dict[str, Any],
    bulkload_result: dict[str, Any],
    log_dir: Path,
    hbase_container: str = DEFAULT_HBASE_CONTAINER,
) -> dict[str, Any]:
    """Compare HBase row counts, total revenue, and sample rows against Hive marts."""
    t0 = time.monotonic()
    gen_id = export_manifest["generation_id"]
    marts = export_manifest["marts"]

    recon: dict[str, Any] = {}
    failures: list[str] = []

    for spec in MART_SPECS:
        name = spec["name"]
        expected = marts[name]
        tbl = expected["hbase_table"]
        rev_qual = spec["revenue_qualifier"]

        hb_rows = _scan_hbase_table_via_shell(hbase_container, tbl)
        hb_count = len(hb_rows)
        hb_total_rev = sum(
            (Decimal(cells[rev_qual]) for cells in hb_rows.values() if rev_qual in cells),
            Decimal("0.00"),
        )
        hb_rev_str = f"{hb_total_rev:.2f}"

        sample_checks: list[dict[str, Any]] = []
        for sample in expected["samples"]:
            rk = sample["row_key"]
            actual_cells = hb_rows.get(rk)
            matched = actual_cells == sample["cells"]
            sample_checks.append(
                {
                    "row_key": rk,
                    "expected": sample["cells"],
                    "actual": actual_cells,
                    "matched": matched,
                }
            )
            if not matched:
                failures.append(
                    f"{tbl} sample mismatch for row_key={rk}: "
                    f"expected={sample['cells']}, actual={actual_cells}"
                )

        if hb_count != expected["row_count"]:
            failures.append(
                f"{tbl} row count mismatch: HBase={hb_count} != Hive={expected['row_count']}"
            )
        if hb_rev_str != expected["total_revenue"]:
            failures.append(
                f"{tbl} revenue mismatch: HBase={hb_rev_str} != Hive={expected['total_revenue']}"
            )

        recon[name] = {
            "hbase_table": tbl,
            "hive_rows": expected["row_count"],
            "hbase_rows": hb_count,
            "hive_total_revenue": expected["total_revenue"],
            "hbase_total_revenue": hb_rev_str,
            "sample_checks": sample_checks,
        }

    result = {
        "run_id": export_manifest["run_id"],
        "generation_id": gen_id,
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_sec": round(time.monotonic() - t0, 3),
        "status": "FAIL" if failures else "PASS",
        "bulkload": bulkload_result,
        "reconciliation": recon,
        "failures": failures,
    }

    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"phase7_hbase_recon_{gen_id}.json"
    log_file.write_text(json.dumps(result, indent=2), encoding="utf-8")
    logger.info("Saved Phase 7 HBase reconciliation report to %s", log_file)

    if failures:
        raise ValueError(
            "Phase 7 HBase reconciliation FAILED (active pointer NOT switched):\n"
            + "\n".join(failures)
        )

    logger.info("Phase 7 HBase reconciliation PASSED for %s", gen_id)
    return result


def publish_active_generation(
    export_manifest: dict[str, Any],
    log_dir: Path,
    hbase_container: str = DEFAULT_HBASE_CONTAINER,
) -> dict[str, Any]:
    """Atomically switch shopstream_meta 'active' pointer to the verified generation."""
    gen_id = export_manifest["generation_id"]
    run_id = export_manifest["run_id"]
    marts = export_manifest["marts"]
    published_at = datetime.now(timezone.utc).isoformat()

    put_lines = [
        f"put '{META_TABLE}', 'active', 'meta:generation', '{gen_id}'",
        f"put '{META_TABLE}', 'active', 'meta:sales_daily_table', '{marts['sales_daily']['hbase_table']}'",
        f"put '{META_TABLE}', 'active', 'meta:customer_summary_table', '{marts['customer_summary']['hbase_table']}'",
        f"put '{META_TABLE}', 'active', 'meta:category_monthly_table', '{marts['category_monthly']['hbase_table']}'",
        f"put '{META_TABLE}', 'active', 'meta:published_at_utc', '{published_at}'",
        f"put '{META_TABLE}', 'active', 'meta:run_id', '{run_id}'",
        f"get '{META_TABLE}', 'active'",
        "exit",
    ]
    _run_hbase_cmd(
        hbase_container,
        "hbase shell -n",
        stdin_text="\n".join(put_lines) + "\n",
        timeout=120,
    )

    record = {
        "status": "PUBLISHED",
        "generation_id": gen_id,
        "run_id": run_id,
        "published_at_utc": published_at,
        "tables": {
            "sales_daily": marts["sales_daily"]["hbase_table"],
            "customer_summary": marts["customer_summary"]["hbase_table"],
            "category_monthly": marts["category_monthly"]["hbase_table"],
        },
    }
    log_dir.mkdir(parents=True, exist_ok=True)
    (log_dir / f"phase7_published_{gen_id}.json").write_text(
        json.dumps(record, indent=2), encoding="utf-8"
    )
    logger.info("Published active HBase generation: %s", gen_id)
    return record
