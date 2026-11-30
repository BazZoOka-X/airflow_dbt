import os
import pendulum
from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.settings import DAGS_FOLDER
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from cosmos import DbtDag, DbtTaskGroup, ProjectConfig, ProfileConfig, RenderConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping, DbtProfileConfigVars


profile_config = ProfileConfig(
    profile_name="Virtex",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres_conn",
        profile_args={"schema": "dwh"},
        dbt_config_vars=DbtProfileConfigVars(
            debug=True,
        )
    )
)

project_config=ProjectConfig(
        dbt_project_path=f"{DAGS_FOLDER}/dbt/virtex",
    )


default_args = {
    'start_date':  pendulum.datetime(2025, 1, 1, tz='Asia/Novosibirsk'),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


DDS_DATASET = Dataset("virtex://dwh/DDS")

with DAG(
    dag_id='DWH_DM',
    default_args=default_args,
    schedule=[DDS_DATASET],
    catchup=False,
    tags=['virtex'],
) as dag:
    
    dm = DbtTaskGroup(
        group_id='DM',
        project_config=project_config,
        profile_config=profile_config,
        render_config=RenderConfig(
            select=["path:models/DWH_DM_",  "path:models/DWH_V_DM_"],
            emit_datasets=False,
            dbt_deps=False,
        ),
        operator_args={
            "should_store_compiled_sql": False,
            "vars" : {
                "execution_date": "{{ (dag_run.queued_at + macros.timedelta(hours=7)).strftime('%Y-%m-%d') }}",
                "date_load": "{{ (dag_run.queued_at + macros.timedelta(hours=7)).strftime('%Y-%m-%d') }}",
                "af_run_queued_at": "{{ dag_run.queued_at }}",
                "dag_id": "{{ dag.dag_id }}",
                "task_id": "{{ task.task_id }}",
            }
        },
    )
    trigered_pl_monthly_load=TriggerDagRunOperator(
        task_id='trigger_dataset',
        trigger_dag_id='pl_monthly_load',
        wait_for_completion=True
    )
    dm>>trigered_pl_monthly_load

