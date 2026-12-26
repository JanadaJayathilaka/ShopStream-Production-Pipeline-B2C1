"""HBase 2.6.2 REST Gateway client for the ShopStream Serving API.

Reads ONLY from HBase (never executes Hive queries).
Supports two transport modes via env vars:
  - HBASE_REST_URL (direct HTTP, e.g. http://127.0.0.1:8085) if port 8085 is published
  - Docker exec curl to the HBase REST Gateway running inside HBASE_CONTAINER
    (default: bigdata-learning-cluster-hbase-master-1 on port 8085)
"""

from __future__ import annotations

import base64
import json
import os
import subprocess
from typing import Any
from urllib.parse import quote

import requests


class ServiceUnavailableError(RuntimeError):
    """Raised when HBase is unreachable or no generation has been published yet."""


class HBaseServingClient:
    """Thin read-only client for HBase 2.6.2 Stargate REST Gateway."""

    def __init__(
        self,
        rest_url: str | None = None,
        hbase_container: str | None = None,
        meta_table: str = "shopstream_meta",
        timeout: int = 30,
    ) -> None:
        self.rest_url = (rest_url or os.getenv("HBASE_REST_URL", "")).rstrip("/")
        self.hbase_container = hbase_container or os.getenv(
            "HBASE_CONTAINER", "bigdata-learning-cluster-hbase-master-1"
        )
        self.container_rest_port = int(os.getenv("HBASE_REST_PORT", "8080"))
        self.meta_table = meta_table
        self.timeout = timeout

    def _http_get_json(self, path: str) -> tuple[int, dict[str, Any] | None]:
        """Perform GET against HBase REST Gateway and return (status_code, parsed_json)."""
        if self.rest_url:
            url = f"{self.rest_url}{path}"
            try:
                resp = requests.get(
                    url,
                    headers={"Accept": "application/json"},
                    timeout=self.timeout,
                )
            except requests.RequestException as exc:
                raise ServiceUnavailableError(f"HBase REST Gateway unreachable: {exc}") from exc
            if resp.status_code == 404:
                return 404, None
            if resp.status_code != 200:
                raise ServiceUnavailableError(
                    f"HBase REST Gateway returned HTTP {resp.status_code}: {resp.text[:200]}"
                )
            return 200, resp.json()

        # Default: call HBase REST Gateway inside the hbase-master container
        internal_url = f"http://127.0.0.1:{self.container_rest_port}{path}"
        cmd = [
            "docker",
            "exec",
            self.hbase_container,
            "curl",
            "-sS",
            "-H",
            "Accept: application/json",
            "-w",
            "\n%{http_code}",
            internal_url,
        ]
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=self.timeout,
                check=False,
            )
        except subprocess.SubprocessError as exc:
            raise ServiceUnavailableError(f"Failed calling HBase REST Gateway: {exc}") from exc

        if proc.returncode != 0:
            raise ServiceUnavailableError(
                "HBase REST Gateway is not running inside "
                f"{self.hbase_container}:{self.container_rest_port}. "
                "Start it with: docker exec -d "
                f"{self.hbase_container} hbase rest start -p {self.container_rest_port}"
            )

        lines = proc.stdout.rsplit("\n", 1)
        body = lines[0] if len(lines) == 2 else ""
        code_str = lines[-1].strip()
        if not code_str.isdigit():
            raise ServiceUnavailableError(f"Unexpected HBase REST response: {proc.stdout[:200]}")

        status_code = int(code_str)
        if status_code == 404:
            return 404, None
        if status_code != 200:
            raise ServiceUnavailableError(
                f"HBase REST Gateway returned HTTP {status_code}: {body[:200]}"
            )
        return 200, json.loads(body) if body.strip() else {"Row": []}

    @staticmethod
    def _decode_rows(payload: dict[str, Any] | None) -> list[tuple[str, dict[str, str]]]:
        """Decode HBase Stargate JSON rows (base64 key/column/value) into plain UTF-8 dicts."""
        if not payload or "Row" not in payload:
            return []
        decoded: list[tuple[str, dict[str, str]]] = []
        for row in payload["Row"]:
            rk = base64.b64decode(row["key"]).decode("utf-8")
            cells: dict[str, str] = {}
            for cell in row.get("Cell", []):
                col = base64.b64decode(cell["column"]).decode("utf-8")
                val = base64.b64decode(cell["$"]).decode("utf-8") if "$" in cell else ""
                cells[col] = val
            decoded.append((rk, cells))
        return decoded

    def get_row(self, table: str, row_key: str) -> dict[str, str] | None:
        encoded_table = quote(table, safe="")
        encoded_key = quote(row_key, safe="")
        status, payload = self._http_get_json(f"/{encoded_table}/{encoded_key}")
        if status == 404:
            return None
        rows = self._decode_rows(payload)
        return rows[0][1] if rows else None

    def scan_prefix(self, table: str, prefix: str) -> list[tuple[str, dict[str, str]]]:
        encoded_table = quote(table, safe="")
        encoded_prefix = quote(prefix, safe="")
        status, payload = self._http_get_json(f"/{encoded_table}/{encoded_prefix}*")
        if status == 404:
            return []
        return self._decode_rows(payload)

    def get_active_generation(self) -> dict[str, str]:
        """Read shopstream_meta/active pointer; raise ServiceUnavailableError if unpublished."""
        row = self.get_row(self.meta_table, "active")
        if not row or "meta:generation" not in row:
            raise ServiceUnavailableError(
                "No data generation has been published to HBase yet."
            )
        return {
            "generation": row["meta:generation"],
            "sales_daily_table": row["meta:sales_daily_table"],
            "customer_summary_table": row["meta:customer_summary_table"],
            "category_monthly_table": row["meta:category_monthly_table"],
            "published_at_utc": row.get("meta:published_at_utc", ""),
        }

