"""ShopStream Production Pipeline DAG (Airflow 3.x).

Currently implements Phase 2:
  1. validate_postgres_source  -> validates PostgreSQL row counts & integrity
  2. extract_to_hdfs_staging   -> consistent REPEATABLE READ snapshot to HDFS staging
  3. verify_and_publish_landing -> checks counts & atomically replaces /shopstream/landing/*

Phases 3-8 (Hive Bronze/Silver/Gold/Marts, HBase HFile bulk load, and API checks)
will chain directly downstream of `verify_and_publish_landing`.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

# Airflow 3 SDK imports with Airflow 2 fallback
try:
    from airflow.sdk import DAG, task
    from airflow.sdk.bases.hook import BaseHook
except ImportError:  # pragma: no cover
    from airflow import DAG
    from airflow.decorators import task
    from airflow.hooks.base import BaseHook

# Ensure student_submission/airflow/include is importable
AIRFLOW_DIR = Path(__file__).resolve().parent.parent
INCLUDE_DIR = AIRFLOW_DIR / "include"
LOG_DIR = AIRFLOW_DIR.parent / "logs"
if str(INCLUDE_DIR) not in sys.path:
    sys.path.insert(0, str(INCLUDE_DIR))

from pg_to_hdfs import (  # noqa: E402
    WebHDFSClient,
    extract_snapshot_to_staging,
    validate_postgres_source,
    verify_and_publish_landing,
)


def _get_pg_params(conn_id: str = "shopstream_postgres") -> dict[str, Any]:
    conn = BaseHook.get_connection(conn_id)
    return {
        "host": conn.host or "localhost",
        "port": conn.port or 5432,
        "dbname": conn.schema or "shopstream",
        "user": conn.login or "postgres",
        "password": conn.password or "",
    }


def _get_hdfs_client(conn_id: str = "cloudera_webhdfs") -> WebHDFSClient:
    conn = BaseHook.get_connection(conn_id)
    return WebHDFSClient(
        host=conn.host or "quickstart.cloudera",
        port=int(conn.port or 50070),
        user=conn.login or "cloudera",
    )


default_args = {
    "owner": "shopstream",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="shopstream_pipeline",
    description="ShopStream Production Pipeline (PostgreSQL -> HDFS -> Hive -> HBase)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["shopstream", "capstone", "phase2"],
) as dag:

    @task()
    def validate_source_task() -> dict[str, int]:
        return validate_postgres_source(_get_pg_params())

    @task()
    def extract_to_staging_task(
        source_counts: dict[str, int],
        **context: Any,
    ) -> dict[str, Any]:
        run_id = context["run_id"]
        manifest = extract_snapshot_to_staging(
            pg_params=_get_pg_params(),
            hdfs_client=_get_hdfs_client(),
            run_id=run_id,
        )
        manifest["validated_source_counts"] = source_counts
        return manifest

    @task()
    def verify_and_publish_task(staging_manifest: dict[str, Any]) -> dict[str, Any]:
        return verify_and_publish_landing(
            hdfs_client=_get_hdfs_client(),
            staging_manifest=staging_manifest,
            log_dir=LOG_DIR,
        )

    counts = validate_source_task()
    staged = extract_to_staging_task(counts)
    verify_and_publish_task(staged)

