import os
import pendulum
from datetime import datetime, timedelta


from airflow import DAG
from airflow.datasets import Dataset
from airflow.settings import DAGS_FOLDER
from airflow.operators.empty import EmptyOperator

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
    ),
)

project_config=ProjectConfig(
        dbt_project_path=f"{DAGS_FOLDER}/dbt/virtex",
    )

default_args = {
    'start_date': pendulum.datetime(2025, 1, 1, tz='Asia/Novosibirsk'),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

RAW_DATASET = Dataset("virtex://dwh/stg_raw")

with DAG(
    dag_id='DWH_RAW',
    default_args=default_args,
    schedule_interval='30 4 * * *',
    catchup=False,
    tags=['virtex'],
) as dag:


    ref = DbtTaskGroup(
        group_id='REF',
        project_config=project_config,
        profile_config=profile_config,
        render_config=RenderConfig(
            select=[
                "path:seeds/",
                "path:models/DWH_REF",
            ],
            emit_datasets=False,
            dbt_deps=False,
            # seed_rendering_behavior=SeedRenderingBehavior.WHEN_SEED_CHANGES,  # опционально
        ),
        operator_args={
            "should_store_compiled_sql": False,
            "vars": {
                "execution_date": "{{ (dag_run.queued_at + macros.timedelta(hours=7)).strftime('%Y-%m-%d') }}",
            },
        },
    )
    
    raw = DbtTaskGroup(
        group_id='RAW',
        project_config=project_config,
        profile_config=profile_config,
        render_config=RenderConfig(
            select=["path:models/DWH_STG_RAW_"],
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

    trigger = EmptyOperator(
        task_id='trigger_dataset',
        outlets=[RAW_DATASET]
    )

    ref >> raw >> trigger