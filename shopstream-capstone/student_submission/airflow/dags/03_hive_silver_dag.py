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

from hive_runner import run_hive_script, verify_silver_reconciliation


# --------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------

HIVE_SERVER_CONTAINER = "bigdata-learning-cluster-hive-server-1"
HIVE_USER = "hive"

SILVER_SQL_SCRIPT = "hive_queries/02_silver_transform.sql"


# --------------------------------------------------------------------
# Connection Helpers
# --------------------------------------------------------------------

def get_hive_params():
    return {
        "container": HIVE_SERVER_CONTAINER,
        "user": HIVE_USER,
    }


# --------------------------------------------------------------------
# Task Callables
# --------------------------------------------------------------------

def run_load_silver(script_rel_path: str):
    result = run_hive_script(
        hive_params=get_hive_params(),
        script_rel_path=script_rel_path,
    )
    print(f"Completed {script_rel_path} in {result['duration_sec']}s")
    return result


def run_verify_silver(**context):
    report = verify_silver_reconciliation(
        ssh_params=get_hive_params(),
        run_id=context["run_id"],
        log_dir=LOG_DIR,
    )
    print(f"Silver reconciliation PASSED: {report['status']}")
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
    dag_id="shopstream_03_hive_silver",
    description="Phase 4: Transform Bronze into typed, deduplicated Hive Silver ORC tables and verify",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["shopstream", "phase4", "silver", "hive"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    load_silver = PythonOperator(
        task_id="load_hive_silver",
        python_callable=run_load_silver,
        op_kwargs={
            "script_rel_path": SILVER_SQL_SCRIPT,
        },
    )

    verify_silver = PythonOperator(
        task_id="verify_silver_reconciliation",
        python_callable=run_verify_silver,
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> load_silver >> verify_silver >> end

