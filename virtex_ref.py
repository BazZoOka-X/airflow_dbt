
import os
import pendulum
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.settings import DAGS_FOLDER

from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, RenderConfig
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

with DAG(
    dag_id='DWH_REF',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['virtex', 'ref'],
) as dag:

    start = EmptyOperator(task_id='start')

    # 1. Слой REF: только модели с тегом 'ref' в папке models/DWH_REF
    ref_group = DbtTaskGroup(
        group_id='REF',
        project_config=project_config,
        profile_config=profile_config,
        render_config=RenderConfig(
            select=["tag:ref,path:models/DWH_REF"],
            emit_datasets=False,
            dbt_deps=False,
        ),
        operator_args={
            "should_store_compiled_sql": False,
            "vars": {
                "execution_date": "{{ (dag_run.queued_at + macros.timedelta(hours=7)).strftime('%Y-%m-%d') }}",
            },
        },
    )
   
    # 2. Слой DDS: только модели с тегом 'ref' в папке models/DDS
    dds_group = DbtTaskGroup(
        group_id='DDS',
        project_config=project_config,
        profile_config=profile_config,
        render_config=RenderConfig(
            select=["tag:ref,path:models/DWH_STG_DDS_"],
            emit_datasets=False,
            dbt_deps=False,
        ),
        operator_args={
            "should_store_compiled_sql": False,
            "vars": {
                "execution_date": "{{ (dag_run.queued_at + macros.timedelta(hours=7)).strftime('%Y-%m-%d') }}",
            },
        },
    )

    # 3. Слой V_DDS: только модели с тегом 'ref' в папке models/V_DDS
    v_dds_group = DbtTaskGroup(
        group_id='V_DDS',
        project_config=project_config,
        profile_config=profile_config,
        render_config=RenderConfig(
            select=["tag:ref,path:models/DWH_STG_V_DDS_"],
            emit_datasets=False,
            dbt_deps=False,
        ),
        operator_args={
            "should_store_compiled_sql": False,
            "vars": {
                "execution_date": "{{ (dag_run.queued_at + macros.timedelta(hours=7)).strftime('%Y-%m-%d') }}",
            },
        },
    )

    end = EmptyOperator(task_id='end')

    # Явный порядок выполнения слоёв
    start >> ref_group >> dds_group >> v_dds_group >> end