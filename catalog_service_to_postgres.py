from __future__ import annotations

import logging
from datetime import datetime, timedelta

import pandas as pd
import requests
from psycopg2.extras import execute_values

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

PG_CONN_ID = "postgres_conn"   


# ---------- словарь справочников ----------
dct_catalog = {
    "spr_nomenklature_category": {
        "table_name": "spr_nomenklature_category",
        "schema": "ref_cs",
        "cols_create": """
            grtmc_desc VARCHAR(128) PRIMARY KEY,
            category   VARCHAR(128)
        """,
        "cols_need": ["grtmc_desc", "category"],
    },
    "vid_productsii_po_bu": {
        "table_name": "vid_productsii_po_bu",
        "schema": "ref_cs",
        "cols_create": """
            napravlenie_productsii varchar(128) NULL,
            vid_productsii         varchar(128) NULL,
            kanal_sbyta            varchar(128) NULL,
            biznes_unit            varchar(128) NULL
        """,
        "cols_need": [
            "napravlenie_productsii",
            "vid_productsii",
            "kanal_sbyta",
            "biznes_unit",
        ],
    },
    "vid_productsii_po_cm": {
        "table_name": "vid_productsii_po_cm",
        "schema": "ref_cs",
        "cols_create": """
            vid_productsii   varchar(128) NULL,
            zavod_nm         varchar(128) NULL,
            centr_masterstva varchar(128) NULL
        """,
        "cols_need": ["vid_productsii", "zavod_nm", "centr_masterstva"],
    },
    "pl_raspredelenie_drugih":{
        "table_name": "pl_raspredelenie_drugih",
        "schema": "ref_cs",
        "cols_create": """
            princip_raspredeleniya   varchar(128) NULL,
            centr_nm        varchar(128) NULL,
            biznes_yunit_nm varchar(128) NULL,
            dtm Date NOT NULL,
            value Decimal(9,3)
        """,
        'rename_cols':{'centr':'centr_nm','biznes_unit_nm':'biznes_yunit_nm'},
        "cols_need": ["princip_raspredeleniya", "centr_nm", "biznes_yunit_nm","dtm","value"],},
    'spr_centr_bu':{"table_name": "spr_centr_bu",
            "schema": "ref_cs",
            "cols_create": """
             biznes_yunit_nm varchar(128) NULL,
             centr         varchar(128) NULL
            """,
            "cols_need": ["biznes_yunit_nm", "centr"],
                },
    'out_spr_cities_static':{"table_name": "out_spr_cities_static",
            "schema": "ref_cs",
            "cols_create": """
             city_nm varchar(128) NULL,
             state_nm         varchar(128) NULL,
             citizen_cnt NUMERIC(18, 2)
            """,
            "cols_need": ["city_nm", "state_nm","citizen_cnt"],},
    'out_spr_salary':{"table_name": "out_spr_salary",
            "schema": "ref_cs",
            "cols_create": """
             subject_nm varchar(128) NULL,
             salary_avg         NUMERIC(18, 2),
             pension_avg NUMERIC(18, 2),
             okrug_nm varchar(128) NULL
            """,
            "cols_need": ["subject_nm", "salary_avg","pension_avg","okrug_nm"],},
    'health_metrics_manual_measures':{'table_name':'health_metrics_manual_measures',
                             "schema": "ref_cs",
                            "cols_create": """ 
                            comment TEXT,  
                            measure_nm varchar(128) NULL     ,
                            "value" NUMERIC(18, 3),
                            measure_type varchar(128) NULL   """    ,
                             "cols_need": ["comment", "measure_nm","value","measure_type"],}
}


# ---------- helpers ----------
def _fetch_snapshot(catalog_code: str) -> dict:
    base_url = Variable.get("CATALOG_SERVICE_URL")
    token = Variable.get("CATALOG_SERVICE_BEARER_TOKEN", default_var="")
    url = f"{base_url.rstrip('/')}/api/catalogs/{catalog_code}/rows/"
    logger.info("GET %s", url)
    resp = requests.get(
        url, headers={"Authorization": f"Bearer {token}"}, timeout=20
    )
    resp.raise_for_status()
    return resp.json()


def obrabotat_json(json_file: dict, cols_need: list[str],rename_cols:dict) -> pd.DataFrame:
    df = pd.json_normalize(json_file.get("rows") or [])
    logger.info(f'{df.columns}')
    df.columns = [str(x).replace("data.", "") for x in df.columns]
    if rename_cols:
        df.rename(columns=rename_cols,inplace=True)
    if cols_need:
        df = df[cols_need]
    return df


# ---------- callable для одной таски ----------
def load_catalog(catalog_code: str, **context) -> None:
    params = dct_catalog[catalog_code]
    schema = params["schema"]
    table_name = params["table_name"]
    cols_create = params["cols_create"]
    cols_need = params["cols_need"]
    rename_cols=params.get("rename_cols",{})
    logger.info("Получаем данные для справочника %s", catalog_code)
    json_file = _fetch_snapshot(catalog_code)

    df = obrabotat_json(json_file, cols_need,rename_cols)
    if df.empty:
        logger.warning("Справочник %s пуст — пропускаем", catalog_code)
        return

    hook = PostgresHook(postgres_conn_id=PG_CONN_ID)
    conn = hook.get_conn()          # psycopg2 connection
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"CREATE TABLE IF NOT EXISTS {schema}.{table_name} ({cols_create});"
            )
            cur.execute(f"TRUNCATE {schema}.{table_name};")

            tuples = [tuple(x) for x in df.to_numpy()]
            insert_cols = ",".join(cols_need)
            query = (
                f"INSERT INTO {schema}.{table_name} ({insert_cols}) VALUES %s"
            )
            execute_values(cur=cur, sql=query, argslist=tuples, page_size=100)

        conn.commit()
        logger.info("Вставлено %s строк в %s.%s", len(df), schema, table_name)
    except Exception:
        conn.rollback()
        logger.exception("Ошибка при загрузке %s", catalog_code)
        raise
    finally:
        conn.close()


# ---------- DAG ----------
default_args = {
    "owner": "sas",
    "depends_on_past": False,
    "start_date": datetime(2026, 12, 6),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="catalog_service_to_postgres",
    default_args=default_args,
    description="Забор справочников из Catalog Service в PostgreSQL",
    schedule="0 0,4,12 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["catalog-service", "dwh"],
) as dag:

    for catalog_code in dct_catalog:
        PythonOperator(
            task_id=f"load_{catalog_code}",
            python_callable=load_catalog,
            op_kwargs={"catalog_code": catalog_code},
        )