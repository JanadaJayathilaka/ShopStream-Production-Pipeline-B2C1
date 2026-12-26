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

from hive_runner import (
    run_hive_script,
    run_quality_checks_sql,
    verify_marts_reconciliation,
)


# --------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------

HIVE_SERVER_CONTAINER = "bigdata-learning-cluster-hive-server-1"
HIVE_USER = "hive"

REFRESH_MARTS_SQL = "hive_queries/05_refresh_marts.sql"
QUALITY_CHECKS_SQL = "validation/quality_checks.sql"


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

def run_refresh_marts(script_rel_path: str):
    result = run_hive_script(
        hive_params=get_hive_params(),
        script_rel_path=script_rel_path,
    )
    print(f"Completed {script_rel_path} in {result['duration_sec']}s")
    return result


def run_quality_checks(script_rel_path: str, **context):
    result = run_quality_checks_sql(
        hive_params=get_hive_params(),
        run_id=context["run_id"],
        log_dir=LOG_DIR,
        script_rel_path=script_rel_path,
    )
    print(f"Saved quality_checks.sql output to {result['output_file']}")
    return result


def run_verify_marts(**context):
    report = verify_marts_reconciliation(
        hive_params=get_hive_params(),
        run_id=context["run_id"],
        log_dir=LOG_DIR,
    )
    print(f"Marts reconciliation PASSED: {report['mart_metrics']}")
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
    dag_id="shopstream_05_hive_marts",
    description="Phase 6: Refresh Hive analytical marts, run quality_checks.sql, and reconcile against fact_sales",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["shopstream", "phase6", "marts", "hive"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    refresh_marts = PythonOperator(
        task_id="refresh_hive_marts",
        python_callable=run_refresh_marts,
        op_kwargs={
            "script_rel_path": REFRESH_MARTS_SQL,
        },
    )

    quality_checks = PythonOperator(
        task_id="run_quality_checks_sql",
        python_callable=run_quality_checks,
        op_kwargs={
            "script_rel_path": QUALITY_CHECKS_SQL,
        },
    )

    verify_marts = PythonOperator(
        task_id="verify_marts_reconciliation",
        python_callable=run_verify_marts,
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> refresh_marts >> quality_checks >> verify_marts >> end

