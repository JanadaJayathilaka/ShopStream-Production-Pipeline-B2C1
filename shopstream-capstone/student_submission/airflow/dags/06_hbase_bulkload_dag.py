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

from hbase_loader import (
    export_marts_to_hdfs,
    generate_and_bulkload_hfiles,
    make_generation_id,
    publish_active_generation,
    verify_hbase_reconciliation,
)
from pg_to_hdfs import DockerHDFSClient


# --------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------

HADOOP_CLIENT_CONTAINER = "bigdata-learning-cluster-client-1"
HIVE_SERVER_CONTAINER = "bigdata-learning-cluster-hive-server-1"
HBASE_MASTER_CONTAINER = "bigdata-learning-cluster-hbase-master-1"
HIVE_USER = "hive"


# --------------------------------------------------------------------
# Connection Helpers
# --------------------------------------------------------------------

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

def run_export_marts(**context):
    gen_id = make_generation_id()
    manifest = export_marts_to_hdfs(
        hive_params=get_hive_params(),
        hdfs_client=get_hdfs_client(),
        generation_id=gen_id,
        run_id=context["run_id"],
    )
    print(f"Exported Hive marts for generation={gen_id}")
    return manifest


def run_generate_and_bulkload(**context):
    ti = context["ti"]
    export_manifest = ti.xcom_pull(task_ids="export_marts_to_hdfs")

    result = generate_and_bulkload_hfiles(
        hdfs_client=get_hdfs_client(),
        export_manifest=export_manifest,
        hbase_container=HBASE_MASTER_CONTAINER,
    )
    print(f"Bulk-loaded HFiles for generation={result['generation_id']}")
    return result


def run_verify_hbase(**context):
    ti = context["ti"]
    export_manifest = ti.xcom_pull(task_ids="export_marts_to_hdfs")
    bulkload_result = ti.xcom_pull(task_ids="generate_and_bulkload_hfiles")

    report = verify_hbase_reconciliation(
        export_manifest=export_manifest,
        bulkload_result=bulkload_result,
        log_dir=LOG_DIR,
        hbase_container=HBASE_MASTER_CONTAINER,
    )
    print(f"HBase reconciliation PASSED for generation={report['generation_id']}")
    return report


def run_publish_generation(**context):
    ti = context["ti"]
    export_manifest = ti.xcom_pull(task_ids="export_marts_to_hdfs")

    record = publish_active_generation(
        export_manifest=export_manifest,
        log_dir=LOG_DIR,
        hbase_container=HBASE_MASTER_CONTAINER,
    )
    print(f"Switched shopstream_meta active pointer -> {record['generation_id']}")
    return record


# --------------------------------------------------------------------
# DAG
# --------------------------------------------------------------------

default_args = {
    "owner": "shopstream",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="shopstream_06_hbase_bulkload",
    description="Phase 7: Export Hive marts, generate HFiles, bulk-load HBase 2.6.2, reconcile, and publish generation",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["shopstream", "phase7", "hbase", "hfile", "bulkload"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    export_marts = PythonOperator(
        task_id="export_marts_to_hdfs",
        python_callable=run_export_marts,
    )

    bulkload_hfiles = PythonOperator(
        task_id="generate_and_bulkload_hfiles",
        python_callable=run_generate_and_bulkload,
    )

    verify_hbase = PythonOperator(
        task_id="verify_hbase_reconciliation",
        python_callable=run_verify_hbase,
    )

    publish_generation = PythonOperator(
        task_id="publish_active_generation",
        python_callable=run_publish_generation,
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> export_marts >> bulkload_hfiles >> verify_hbase >> publish_generation >> end

