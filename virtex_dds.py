import os
import pendulum
from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.settings import DAGS_FOLDER
from airflow.operators.empty import EmptyOperator
from airflow.models.param import Param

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

RAW_DATASET = Dataset("virtex://dwh/stg_raw")
DDS_DATASET = Dataset("virtex://dwh/DDS")

with DAG(
    dag_id='DWH_DDS',
    default_args=default_args,
    schedule=[RAW_DATASET],
    catchup=False,
    tags=['virtex'],
    params={
        "execution_date": Param(
            "2026-01-01", # параметр для динамического задания даты выполнения DAG
            type="string",
            format="date",
        ),
    },
) as dag:
    
    dds = DbtTaskGroup(
        group_id='DDS',
        project_config=project_config,
        profile_config=profile_config,
        render_config=RenderConfig(
            select=["path:models/DWH_STG_DDS_", "path:models/DWH_STG_V_DDS_"],
            emit_datasets=False,
            dbt_deps=False,
        ),
        operator_args={
            "should_store_compiled_sql": False,
            "vars" : {
                "execution_date": """
                        {%- if params.execution_date == '2026-01-01' -%}
                            {{ (dag_run.queued_at + macros.timedelta(hours=7)).strftime('%Y-%m-%d') }}
                        {%- else -%}
                            {{ params.execution_date }}
                        {%- endif -%}
                    """,
                "date_load": "{{ (dag_run.queued_at + macros.timedelta(hours=7)).strftime('%Y-%m-%d') }}",
                "af_run_queued_at": """
                        {%- if params.execution_date == '2026-01-01' -%}
                            {{ (dag_run.queued_at + macros.timedelta(hours=7)).strftime('%Y-%m-%d') }}
                        {%- else -%}
                            {{ params.execution_date }}
                        {%- endif -%}
                    """,
                "dag_id": "{{ dag.dag_id }}",
                "task_id": "{{ task.task_id }}",
            }
        },
    )

    trigger = EmptyOperator(
        task_id='trigger_dataset',
        outlets=[DDS_DATASET]
    )

    dds >> trigger

