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

from hive_runner import run_hive_script, verify_bronze_reconciliation
from pg_to_hdfs import DockerHDFSClient


# --------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------

PG_CONN = "shopstream_postgres"
HADOOP_CLIENT_CONTAINER = "bigdata-learning-cluster-client-1"
HIVE_SERVER_CONTAINER = "bigdata-learning-cluster-hive-server-1"
HIVE_USER = "hive"

BRONZE_SQL_SCRIPT = "hive_queries/01_bronze_load.sql"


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
    return DockerHDFSClient(container=HADOOP_CLIENT_CONTAINER)


def get_hive_params():
    return {
        "container": HIVE_SERVER_CONTAINER,
        "user": HIVE_USER,
    }


# --------------------------------------------------------------------
# Task Callables
# --------------------------------------------------------------------

def run_load_bronze(script_rel_path: str):
    result = run_hive_script(
        hive_params=get_hive_params(),
        script_rel_path=script_rel_path,
    )
    print(f"Completed {script_rel_path} in {result['duration_sec']}s")
    return result


def run_verify_bronze(**context):
    report = verify_bronze_reconciliation(
        pg_params=get_pg_params(),
        hdfs_client=get_hdfs_client(),
        ssh_params=get_hive_params(),
        run_id=context["run_id"],
        log_dir=LOG_DIR,
    )
    print(f"Bronze reconciliation PASSED: {report['reconciliation']}")
    return report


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
    dag_id="shopstream_02_hive_bronze",
    description="Phase 3: Load Hive Bronze ORC tables and reconcile counts across 4 layers",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["shopstream", "phase3", "bronze", "hive"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    load_bronze = PythonOperator(
        task_id="load_hive_bronze",
        python_callable=run_load_bronze,
        op_kwargs={
            "script_rel_path": BRONZE_SQL_SCRIPT,
        },
    )

    verify_bronze = PythonOperator(
        task_id="verify_bronze_reconciliation",
        python_callable=run_verify_bronze,
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> load_bronze >> verify_bronze >> end
