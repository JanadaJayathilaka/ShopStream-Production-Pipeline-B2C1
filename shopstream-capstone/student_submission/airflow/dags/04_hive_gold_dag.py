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

from hive_runner import run_hive_script, verify_gold_reconciliation


# --------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------

PG_CONN = "shopstream_postgres"
HIVE_SERVER_CONTAINER = "bigdata-learning-cluster-hive-server-1"
HIVE_USER = "hive"

GOLD_DIMENSIONS_SQL = "hive_queries/03_load_dimensions.sql"
GOLD_FACTS_SQL = "hive_queries/04_load_facts.sql"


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


def get_hive_params():
    return {
        "container": HIVE_SERVER_CONTAINER,
        "user": HIVE_USER,
    }


# --------------------------------------------------------------------
# Task Callables
# --------------------------------------------------------------------

def run_load_gold_script(script_rel_path: str):
    result = run_hive_script(
        hive_params=get_hive_params(),
        script_rel_path=script_rel_path,
    )
    print(f"Completed {script_rel_path} in {result['duration_sec']}s")
    return result


def run_verify_gold(**context):
    report = verify_gold_reconciliation(
        pg_params=get_pg_params(),
        hive_params=get_hive_params(),
        run_id=context["run_id"],
        log_dir=LOG_DIR,
    )
    print(f"Gold reconciliation PASSED: {report['hive_gold_metrics']}")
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
    dag_id="shopstream_04_hive_gold",
    description="Phase 5: Load Hive Gold dimensions then fact_sales and verify against PostgreSQL reference",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["shopstream", "phase5", "gold", "hive"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    load_gold_dimensions = PythonOperator(
        task_id="load_gold_dimensions",
        python_callable=run_load_gold_script,
        op_kwargs={
            "script_rel_path": GOLD_DIMENSIONS_SQL,
        },
    )

    load_gold_facts = PythonOperator(
        task_id="load_gold_facts",
        python_callable=run_load_gold_script,
        op_kwargs={
            "script_rel_path": GOLD_FACTS_SQL,
        },
    )

    verify_gold = PythonOperator(
        task_id="verify_gold_reconciliation",
        python_callable=run_verify_gold,
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> load_gold_dimensions >> load_gold_facts >> verify_gold >> end

