"""
DAG для загрузки всех месяцев 2026 года помесячно в одном запуске
Запрос: агрегированные данные по выручке из dwh_dm.cd_vyruchka_pl
Airflow 2.10+
"""

from datetime import datetime, timedelta
import logging

import pandas as pd
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.exceptions import AirflowException

default_args = {
    'owner': 'adm',
    'depends_on_past': False,
    'start_date': datetime(2026, 8, 3),
    # 'email_on_failure': True,
    # 'email_on_retry': False,
    # 'email': ['xttbevr@gmail.com'],
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
}

dag = DAG(
    dag_id='pl_metrics',
    default_args=default_args,
    description='Сбор доходов для PL',
    schedule=None,  # Только ручной запуск
    tags=[ 'pl','dwh_serving'],
    max_active_runs=1,
    doc_md="""
    ### DAG загрузки всех метрик для PL.
    """,
)

# --- SQL для создания целевой таблицы (один оператор за раз) ---
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS dwh_serving.pl_metrics_py (
    id SERIAL PRIMARY KEY,
    dtm DATE NOT NULL,
    summa DECIMAL(18, 3) DEFAULT 0,
    biznes_yunit_nm VARCHAR(255) NOT NULL,
    podrazdelenie_nm VARCHAR(255) NOT NULL ,
    vid VARCHAR(255) NOT NULL,
    row_type VARCHAR(255) NOT NULL,
    gruppa_nm VARCHAR(255) ,
    podgruppa_nm VARCHAR(255) ,
    statya_nm VARCHAR(255) ,
    load_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""

CREATE_INDEXES_SQL = """
CREATE INDEX IF NOT EXISTS idx_pl_metrics_dtm
    ON dwh_serving.pl_metrics_py(dtm);
CREATE INDEX IF NOT EXISTS idx_pl_metrics_biznes_yunit
    ON dwh_serving.pl_metrics_py(biznes_yunit_nm);
CREATE INDEX IF NOT EXISTS idx_pl_metrics_load
    ON dwh_serving.pl_metrics_py(load_dt);
"""

COMMENTS_SQL = """
COMMENT ON TABLE dwh_serving.pl_metrics_py IS 'Агрегированные данные по выручке с кластеризацией';
COMMENT ON COLUMN dwh_serving.pl_metrics_py.dtm IS 'Период (дата начала месяца)';
COMMENT ON COLUMN dwh_serving.pl_metrics_py.summa IS 'Сумма по виду, может быть себестоимостью или др.';
COMMENT ON COLUMN dwh_serving.pl_metrics_py.biznes_yunit_nm IS 'БЮ';
COMMENT ON COLUMN dwh_serving.pl_metrics_py.load_dt IS 'Дата и время загрузки';
COMMENT ON COLUMN dwh_serving.pl_metrics_py.updated_dt IS 'Дата и время последнего обновления';
"""

# Все колонки, которые ожидаем в итоговом df (без служебных)
ALL_COLUMNS = [
    'dtm',
    'summa',
    'biznes_yunit_nm',
    'podrazdelenie_nm',
    'vid',
    'row_type',
    'gruppa_nm',
    'podgruppa_nm',
    'statya_nm',
]

# Колонки, которые обязаны быть NOT NULL в df (пустые строки недопустимы)
NOT_NULL_COLUMNS = [
    'dtm',
    'biznes_yunit_nm',
    'podrazdelenie_nm'
]

NUMERIC_COLUMNS = ['summa']

PARAMS_DCT = {
    'dohodi_zavod': {
        'query': """
            SELECT
                date_trunc('month', h.period_dt)::date AS dtm,
                SUM(h.sebestoimost_proizv_amt) AS summa,
                COALESCE(z.biznes_yunit_dlya_pechati_nm, 'Не определено') AS biznes_yunit_nm,
                COALESCE(z.podrazdelenie_dlya_pechati_nm,'Не определено') AS podrazdelenie_nm
            FROM dwh_dm.cd_health_metrics_py AS h
            LEFT JOIN dwh_v_dds.struktura_predpriyatiya AS z
                ON z.podrazdelenie_nm = h.zavod_nm
                            WHERE h.zavod_nm <>'Привлеченный ассортимент'
            GROUP BY
                date_trunc('month', h.period_dt)::date,
                z.biznes_yunit_dlya_pechati_nm,
                z.podrazdelenie_dlya_pechati_nm
        """,
         'vid':'ДОХОДЫ',
        'rename_cols': None,
        'row_type':''
    },
    'rashodi': {
        'query': """
           SELECT
                date_trunc('month', period_dt)::date AS dtm,
                statya_byudzheta_nm AS statya_nm,
                statya_byudzheta_gruppa_nm AS gruppa_nm,
                statya_byudzheta_podgruppa_nm AS podgruppa_nm,
                coalesce(biznes_yunit_dlya_pechati_nm,'Не определено') AS biznes_yunit_nm,
                coalesce(podrazdelenie_dlya_pechati_nm,'Не определено') AS podrazdelenie_nm,
                SUM(summa_amt) AS summa
            FROM dwh_v_dm.cd_bdr
            where period_dt::date>='2026-01-01'::date 
            GROUP BY
                date_trunc('month', period_dt)::date,
                statya_byudzheta_nm,
                statya_byudzheta_gruppa_nm,
                statya_byudzheta_podgruppa_nm,
                biznes_yunit_dlya_pechati_nm,
                podrazdelenie_dlya_pechati_nm 
        """,
        'rename_cols': None,
        'vid':'ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ',
        'dropna_cols':[]
    },
    'dohodi_cv':{'query':f'''          SELECT
              date_trunc('month', h.period_dt)::date AS dtm,cluster as biznes_yunit_nm,'нет' as podrazdelenie_nm,
                SUM(h.vyruchka_amt) AS summa
            FROM dwh_dm.cd_health_metrics_py AS h
                            WHERE cluster in ('LAV-company','QSR и СТМ','GOURMIX HoReCa','Коммерция и Маркетинг') 
                            group by dtm,cluster,podrazdelenie_nm  ''' ,
        'rename_cols': None,
        'vid':'ДОХОДЫ',
        'dropna_cols':[]}
}


def process_part(name_part, part_params, **context):
    logging.info("🔄 Начинаем обработку %s...", name_part)
    pg_hook = PostgresHook(postgres_conn_id='postgres_conn')
    query = part_params.get('query')
    rename_cols = part_params.get('rename_cols')
    vid=part_params.get('vid',None)
    
    try:
        logging.info("📊 Извлекаем данные за %s...", name_part)
        df = pg_hook.get_pandas_df(query)
    except Exception as e:
        logging.error("Ошибка извлечения %s: %s", name_part, str(e)[:500])
        raise AirflowException(f"Ошибка извлечения {name_part}: {e}")

    if df.empty:
        logging.warning("⚠️ Данные за %s не найдены", name_part)
        raise AirflowException(f"Нет данных за {name_part}")

    logging.info("✅ Извлечено %d записей за %s", len(df), name_part)
    if vid is not None:
        df['vid']=vid
    df['row_type']=name_part
    if rename_cols:
        df.rename(columns=rename_cols, inplace=True)

    # Добиваем недостающие колонки пустыми значениями
    cols_lost = [c for c in ALL_COLUMNS if c not in df.columns]
    if cols_lost:
        logging.info(
            "Не хватает колонок в %s, будут созданы пустые: %s",
            name_part, ", ".join(cols_lost),
        )
        for col in cols_lost:
            df[col] = ''

    # Удаляем лишние колонки
    cols_not_need = [c for c in df.columns if c not in ALL_COLUMNS]
    if cols_not_need:
        logging.info(
            "Лишние колонки в %s, будут удалены: %s",
            name_part, ", ".join(cols_not_need),
        )
        df.drop(columns=cols_not_need, inplace=True)

    # Приводим порядок колонок к ALL_COLUMNS
    df = df[ALL_COLUMNS]

    # Приводим числовые колонки
    for col in NUMERIC_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0)

    # Валидация NOT NULL
    for col in NOT_NULL_COLUMNS:
        if col in df.columns:
            bad = df[col].isna() | (df[col].astype(str).str.strip() == '')
            if bad.any():
                logging.warning(
                    "В %s колонка %s содержит %d пустых значений",
                    name_part, col, int(bad.sum()),
                )
            

    return df


def load_df(df):
    if df is None or df.empty:
        # Страховка: сюда не должны попадать с пустым df
        raise AirflowException("load_df вызван с пустым DataFrame — таблица не изменена")

    pg_hook = PostgresHook(postgres_conn_id='postgres_conn')
    connection = pg_hook.get_conn()
    cursor = connection.cursor()
    total_loaded = 0

    insert_columns = [c for c in ALL_COLUMNS if c != 'id']
    placeholders = ", ".join(["%s"] * len(insert_columns))
    columns_sql = ", ".join(insert_columns)

    insert_query = f"""
        INSERT INTO dwh_serving.pl_metrics_py ({columns_sql})
        VALUES ({placeholders})
    """

    try:
        cursor.execute("BEGIN")

        # 1. Полная очистка целевой таблицы (в той же транзакции)
        cursor.execute("DELETE FROM dwh_serving.pl_metrics_py")
        logging.info("🧹 Целевая таблица очищена перед перезаписью")

        # 2. Подготовка записей
        records = [
            tuple(None if pd.isna(v) else v for v in row)
            for row in df[insert_columns].itertuples(index=False, name=None)
        ]

        if not records:
            # На всякий случай: не удаляем данные, если вставлять нечего
            raise AirflowException("Нет записей для вставки — таблица не изменена")

        # 3. Вставка батчами
        batch_size = 1000
        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            cursor.executemany(insert_query, batch)
            total_loaded += len(batch)

        connection.commit()
        logging.info("✅ Успешно загружено %d записей (таблица перезаписана).", total_loaded)

        # 4. Валидация
        cursor.execute("""
            SELECT COUNT(*) AS total_records, COALESCE(SUM(summa), 0) AS total_sum
            FROM dwh_serving.pl_metrics_py
        """)
        total, total_sum = cursor.fetchone()
        logging.info("📊 Итог: %s записей, сумма: %s", total, total_sum)

    except Exception as e:
        connection.rollback()
        logging.error("❌ Ошибка при загрузке, изменения откатаны: %s", e)
        raise
    finally:
        cursor.close()
        connection.close()

    return f"Загружено {total_loaded} записей (полная перезапись)"


def process_all_months(**context):
    result_df = pd.DataFrame()
    parts_status = {}

    for name_part, part_params in PARAMS_DCT.items():
        try:
            df = process_part(name_part, part_params, **context)
        except AirflowException as e:
            # process_part уже кидает исключение при пустом df,
            # но зафиксируем статус для лога
            logging.error("❌ Часть %s не собрана: %s", name_part, e)
            raise AirflowException(
                f"Данные по части '{name_part}' не получены — "
                f"целевая таблица не будет изменена. Причина: {e}"
            )

        parts_status[name_part] = len(df)
        result_df = pd.concat([result_df, df], axis=0, ignore_index=True)

    # Дополнительная общая проверка
    if result_df.empty:
        raise AirflowException(
            "Итоговый DataFrame пуст — целевая таблица не будет изменена"
        )

    logging.info("=" * 60)
    logging.info("📊 МЕТРИКИ ГОТОВЫ, строк: %d, части: %s",
                 len(result_df), parts_status)
    logging.info("=" * 60)

    load_df(result_df)
    return "Таблица pl_metrics_py перезаписана"


# --- Операторы ---
start = EmptyOperator(task_id='start', dag=dag)

create_table = PostgresOperator(
    task_id='create_table',
    postgres_conn_id='postgres_conn',
    sql=CREATE_TABLE_SQL,
    dag=dag,
)

create_indexes = PostgresOperator(
    task_id='create_indexes',
    postgres_conn_id='postgres_conn',
    sql=CREATE_INDEXES_SQL,
    split_statements=True,
    dag=dag,
)

add_comments = PostgresOperator(
    task_id='add_comments',
    postgres_conn_id='postgres_conn',
    sql=COMMENTS_SQL,
    split_statements=True,
    dag=dag,
)

process_all = PythonOperator(
    task_id='process_all_months',
    python_callable=process_all_months,
    dag=dag,
)

end = EmptyOperator(task_id='end', dag=dag)

# --- Последовательность ---
start >> create_table >> create_indexes >> add_comments >> process_all >> end