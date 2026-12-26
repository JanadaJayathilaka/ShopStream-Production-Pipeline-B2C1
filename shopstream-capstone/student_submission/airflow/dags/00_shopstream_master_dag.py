from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator


# --------------------------------------------------------------------
# DAG
# --------------------------------------------------------------------

default_args = {
    "owner": "shopstream",
    "depends_on_past": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="shopstream_00_master_pipeline",
    description="Master orchestrator: triggers ShopStream phase DAGs in strict dependency order",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["shopstream", "master", "orchestrator"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    trigger_01_extract = TriggerDagRunOperator(
        task_id="trigger_01_extract_pg_to_hdfs",
        trigger_dag_id="shopstream_01_extract_pg_to_hdfs",
        wait_for_completion=True,
        poke_interval=5,
        failed_states=["failed"],
        allowed_states=["success"],
    )

    trigger_02_bronze = TriggerDagRunOperator(
        task_id="trigger_02_hive_bronze",
        trigger_dag_id="shopstream_02_hive_bronze",
        wait_for_completion=True,
        poke_interval=5,
        failed_states=["failed"],
        allowed_states=["success"],
    )

    trigger_03_silver = TriggerDagRunOperator(
        task_id="trigger_03_hive_silver",
        trigger_dag_id="shopstream_03_hive_silver",
        wait_for_completion=True,
        poke_interval=5,
        failed_states=["failed"],
        allowed_states=["success"],
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> trigger_01_extract >> trigger_02_bronze >> trigger_03_silver >> end
