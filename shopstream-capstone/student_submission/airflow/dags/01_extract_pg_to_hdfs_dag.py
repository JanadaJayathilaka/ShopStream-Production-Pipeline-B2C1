from datetime import datetime, timedelta
from pathlib import Path
import sys

# --------------------------------------------------------------------
# Make sure include modules can be imported
# --------------------------------------------------------------------

AIRFLOW_DIR = Path(__file__).resolve().parent.parent
INCLUDE_DIR = AIRFLOW_DIR / "include"
LOG_DIR = AIRFLOW_DIR.parent / "logs"

if str(INCLUDE_DIR) not in sys.path:
    sys.path.insert(0, str(INCLUDE_DIR))

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk.bases.hook import BaseHook

from pg_to_hdfs import (
    WebHDFSClient,
    extract_snapshot_to_staging,
    validate_postgres_source,
    verify_and_publish_landing,
)


# --------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------

PG_CONN = "shopstream_postgres"
HDFS_CONN = "cloudera_webhdfs"


# --------------------------------------------------------------------
# Connection Helpers
# --------------------------------------------------------------------

def get_pg_params():
    conn = BaseHook.get_connection(PG_CONN)
    return {
        "host": conn.host or "localhost",
        "port": conn.port or 5432,
        "dbname": conn.schema or "shopstream",
        "user": conn.login or "postgres",
        "password": conn.password or "",
    }


def get_hdfs_client():
    conn = BaseHook.get_connection(HDFS_CONN)
    return WebHDFSClient(
        host=conn.host or "quickstart.cloudera",
        port=int(conn.port or 50070),
        user=conn.login or "cloudera",
    )


# --------------------------------------------------------------------
# Task Callables
# --------------------------------------------------------------------

def run_validate_source():
    counts = validate_postgres_source(get_pg_params())
    print(f"Validated PostgreSQL source counts: {counts}")
    return counts


def run_extract_to_staging(**context):
    ti = context["ti"]
    source_counts = ti.xcom_pull(task_ids="validate_postgres_source")

    manifest = extract_snapshot_to_staging(
        pg_params=get_pg_params(),
        hdfs_client=get_hdfs_client(),
        run_id=context["run_id"],
    )
    manifest["validated_source_counts"] = source_counts

    print(f"Staged all 5 tables to {manifest['staging_run_dir']}")
    return manifest


def run_verify_and_publish(**context):
    ti = context["ti"]
    staging_manifest = ti.xcom_pull(task_ids="extract_pg_to_hdfs_staging")

    summary = verify_and_publish_landing(
        hdfs_client=get_hdfs_client(),
        staging_manifest=staging_manifest,
        log_dir=LOG_DIR,
    )

    print(f"Published verified HDFS landing extracts for run_id={summary['run_id']}")
    return summary


# --------------------------------------------------------------------
# DAG
# --------------------------------------------------------------------

default_args = {
    "owner": "shopstream",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="shopstream_01_extract_pg_to_hdfs",
    description="Phase 2: Validate PostgreSQL and extract consistent snapshot to HDFS landing",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["shopstream", "phase2", "extract", "hdfs"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    validate_source = PythonOperator(
        task_id="validate_postgres_source",
        python_callable=run_validate_source,
    )

    extract_to_staging = PythonOperator(
        task_id="extract_pg_to_hdfs_staging",
        python_callable=run_extract_to_staging,
    )

    verify_and_publish = PythonOperator(
        task_id="verify_and_publish_hdfs_landing",
        python_callable=run_verify_and_publish,
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> validate_source >> extract_to_staging >> verify_and_publish >> end
