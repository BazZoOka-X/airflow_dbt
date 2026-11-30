from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "analytics_team",
    "depends_on_past": False,
    "start_date": datetime(2026, 11, 9),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="chek_users",
    default_args=default_args,
    schedule_interval="0 2 * * *",
    catchup=False,
    tags=["dbt", "docs", "manifest", "yc-storage"],
) as dag:

    # Шаг 1: проверка сервисного аккаунта через yc (без установки aws)
    check_sa = BashOperator(
        task_id="check_service_account",
        bash_command="""
            echo "=== Проверка сервисного аккаунта ==="
            yc iam service-account get --id "$(yc iam service-account list --format json | jq -r '.[0].id')"
        """,
    )

    # Шаг 2: компиляция DBT
    compile_dbt = BashOperator(
        task_id="compile_dbt",
        bash_command="""
            cd /opt/dbt/project
            dbt compile --target prod
        """,
    )

    # Шаг 3: генерация HTML-документации
    generate_docs = BashOperator(
        task_id="generate_dbt_docs",
        bash_command="""
            cd /opt/dbt/project
            dbt docs generate --target-path target/site
        """,
    )

    # Шаг 4: загрузка артефактов через yc s3 (S3‑compatible API)
    upload_artifacts = BashOperator(
        task_id="upload_to_object_storage",
        bash_command="""
            DATE_TAG=$(date +%Y-%m-%d)
            PROJECT_DIR="/opt/dbt/project"
            BUCKET="dagbucket1"

            # Загрузка manifest.json
            yc s3 cp "${PROJECT_DIR}/target/manifest.json" \
                "s3://${BUCKET}/dbt/manifest/${DATE_TAG}/manifest.json"

            # Загрузка HTML-документации (вся папка site/)
            yc s3 sync "${PROJECT_DIR}/target/site" \
                "s3://${BUCKET}/dbt/docs/${DATE_TAG}/"

            echo "Артефакты загружены в s3://${BUCKET} для даты ${DATE_TAG}"
        """,
    )
    # >> compile_dbt >> generate_docs >> upload_artifacts
    check_sa 
