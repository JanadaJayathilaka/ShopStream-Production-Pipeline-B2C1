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

    trigger_04_gold = TriggerDagRunOperator(
        task_id="trigger_04_hive_gold",
        trigger_dag_id="shopstream_04_hive_gold",
        wait_for_completion=True,
        poke_interval=5,
        failed_states=["failed"],
        allowed_states=["success"],
    )

    trigger_05_marts = TriggerDagRunOperator(
        task_id="trigger_05_hive_marts",
        trigger_dag_id="shopstream_05_hive_marts",
        wait_for_completion=True,
        poke_interval=5,
        failed_states=["failed"],
        allowed_states=["success"],
    )

    trigger_06_hbase = TriggerDagRunOperator(
        task_id="trigger_06_hbase_bulkload",
        trigger_dag_id="shopstream_06_hbase_bulkload",
        wait_for_completion=True,
        poke_interval=5,
        failed_states=["failed"],
        allowed_states=["success"],
    )

    trigger_07_api = TriggerDagRunOperator(
        task_id="trigger_07_api_verify",
        trigger_dag_id="shopstream_07_api_verify",
        wait_for_completion=True,
        poke_interval=5,
        failed_states=["failed"],
        allowed_states=["success"],
    )

    end = EmptyOperator(
        task_id="end"
    )

    (
        start
        >> trigger_01_extract
        >> trigger_02_bronze
        >> trigger_03_silver
        >> trigger_04_gold
        >> trigger_05_marts
        >> trigger_06_hbase
        >> trigger_07_api
        >> end
    )
