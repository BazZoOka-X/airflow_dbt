"""
DAG для загрузки всех метрик, сгруппированных по параметрам.
Airflow 2.10+

Схема работы:
  ensure_table -> truncate_staging -> load_to_staging -> swap_tables -> drop_staging

Основная таблица "мигает" только на время swap_tables (доли секунды).
"""

from datetime import datetime, timedelta
import logging

import pandas as pd
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

pd.set_option("expand_frame_repr", False)
pd.set_option("display.max_colwidth", None)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Константы
# ---------------------------------------------------------------------------
TARGET_TABLE = "dwh_serving.health_metrics_only"
STAGING_TABLE = "dwh_serving.health_metrics_only_stg"

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
    id SERIAL PRIMARY KEY,
    param_1 VARCHAR(255),
    param_2 VARCHAR(255),
    param_3 VARCHAR(255),
    param_4 VARCHAR(255),
    parametr VARCHAR(255) NOT NULL,
    variable VARCHAR(255) NOT NULL,
    value DECIMAL(18, 2) DEFAULT 0,
    load_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_health_metrics_only_variable
    ON {TARGET_TABLE}(variable);

COMMENT ON TABLE {TARGET_TABLE} IS 'Агрегированные данные по выручке с кластеризацией';
COMMENT ON COLUMN {TARGET_TABLE}.param_1  IS 'Параметр группировки 1';
COMMENT ON COLUMN {TARGET_TABLE}.param_2  IS 'Параметр группировки 2';
COMMENT ON COLUMN {TARGET_TABLE}.param_3  IS 'Параметр группировки 2';
COMMENT ON COLUMN {TARGET_TABLE}.param_4  IS 'Параметр группировки 2';
COMMENT ON COLUMN {TARGET_TABLE}.parametr IS 'Параметр даты (месяц/квартал/год)';
COMMENT ON COLUMN {TARGET_TABLE}.variable IS 'Метрика';
COMMENT ON COLUMN {TARGET_TABLE}.load_dt  IS 'Дата и время загрузки';
COMMENT ON COLUMN {TARGET_TABLE}.updated_dt IS 'Дата и время последнего обновления';
"""

# Staging создаётся как копия структуры основной таблицы (без данных)
CREATE_STAGING_SQL = f"""
CREATE TABLE IF NOT EXISTS {STAGING_TABLE}
    (LIKE {TARGET_TABLE} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES);
"""

INSERT_SQL = f"""
INSERT INTO {STAGING_TABLE}
    (param_1, param_2,param_3, param_4, parametr, variable, value)
VALUES
    (%s, %s,%s, %s, %s, %s, %s)
"""

# Атомарный своп: всё в одной транзакции
SWAP_SQL = f"""
BEGIN;
TRUNCATE TABLE {TARGET_TABLE} RESTART IDENTITY;
INSERT INTO {TARGET_TABLE}
    (param_1, param_2,param_3, param_4, parametr, variable, value, load_dt, updated_dt)
SELECT
    param_1, param_2,param_3, param_4, parametr, variable, value, load_dt, updated_dt
FROM {STAGING_TABLE};
COMMIT;
"""

NULLABLE_COLUMNS = ["param_1", "param_2","param_3", "param_4"]
NUMERIC_COLUMNS = ["value"]
ALL_COLUMNS = ["param_1", "param_2","param_3", "param_4", "parametr", "variable", "value"]
INSERT_COLUMNS = ALL_COLUMNS

DICT_OF_METRICS = {
    "prirost_weight": {
        "query": """
           SELECT period_dt, param_1, param_2,param_3, param_4,weight, kolichestvo_cnt, vyruchka_amt,
                   lfl_by_year, lfl_by_month, lfl_by_quarter, lfl_by_week,
                   month_comparison, week_comparison, quarter_comparison, year_comparison
            FROM (
                SELECT
                    period_dt,
                    COALESCE(zavod_nm, 'Привлеченный ассортимент') AS param_1,marka_nm as param_3,nomenklatura_nm as param_4,
                    coalesce(category,'Нет данных')as param_2,
                    SUM(kolichestvo_cnt * netto_amt) AS weight,
                    SUM(kolichestvo_cnt / vlozhimost_cnt) AS kolichestvo_cnt,
                    SUM(vyruchka_amt) AS vyruchka_amt
                FROM dwh_dm.cd_vyruchka_pl chmp left outer join (select  grtmc_desc,category FROM dwh_v_dds.ref_pl_spravochnik_grupp  ) as t2 
on chmp.grtmc_desc=t2.grtmc_desc   
where chmp.grtmc_desc<>'Нет данных'
                GROUP BY period_dt, category, zavod_nm,marka_nm,nomenklatura_nm
            ) AS t1
            LEFT OUTER JOIN (
                SELECT calendar_date, lfl_by_year, lfl_by_month, lfl_by_quarter,
                       lfl_by_week, month_comparison, week_comparison,
                       quarter_comparison, year_comparison
                FROM dwh_serving.caledar_lfl
            ) AS spr ON spr.calendar_date = t1.period_dt
        """,
        "sinonim": "weight",
        "atrs_group_by": ["param_1", "param_2","param_3", "param_4"],
        "agg_func": {"weight": "sum",'kolichestvo_cnt':'sum'},
    },
    # 'Новинки':{'query':f''' select  nomenklatura_nm,min(period_dt ) as f_sale,sum(vyruchka_amt) as vyruchka_amt
    # from dwh_dm.cd_vyruchka_pl
    #   where zavod_nm is not null
    #   group by nomenklatura_nm   ''',
    #                                 'sinonim':'newbies',
    #                                 'atrs_group_by':[],
    #                                 'agg_func':{'vyruchka_amt':'sum','nomenklatura_nm':'nunique',
    # }}
}

LFL_TO_COMP = {
    "lfl_by_year": "year_comparison",
    "lfl_by_month": "month_comparison",
    "lfl_by_quarter": "quarter_comparison",
    "lfl_by_week": "week_comparison",
}


# ---------------------------------------------------------------------------
# Утилиты
# ---------------------------------------------------------------------------
def _get_df(sql: str) -> pd.DataFrame:
    return PostgresHook(postgres_conn_id="postgres_conn").get_pandas_df(sql)


def _execute(sql: str, autocommit: bool = False) -> None:
    hook = PostgresHook(postgres_conn_id="postgres_conn")
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
        logger.info("✅ Выполнено: %s", sql.strip().splitlines()[0])
    except Exception:
        conn.rollback()
        logger.exception("❌ Ошибка SQL: %s", sql)
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Трансформация
# ---------------------------------------------------------------------------
def process_params(metric_name: str, params: dict) -> pd.DataFrame:
    """
    Возвращает DataFrame в формате:
    param_1, param_2,param_3, param_4, parametr, variable, value
    """
    sql = params["query"]
    group_by = list(params.get("atrs_group_by", []))
    agg_func = params.get("agg_func", {})
    sinonim = params.get("sinonim", "")

    logger.info("📊 Извлекаем данные для метрики '%s'", metric_name)
    df = _get_df(sql)

    if df.empty:
        logger.warning("⚠️ Данные для '%s' не найдены", metric_name)
        return pd.DataFrame(columns=ALL_COLUMNS)

    if metric_name == "Новинки":
        df["f_sale"] = pd.to_datetime(df["f_sale"], errors="coerce")
        df["now"] = datetime.now()
        df["rz"] = (df["now"] - df["f_sale"]).dt.days
        df["parametr"] = sinonim
        df = df.loc[df["rz"] < 1000]
        df = df.groupby(["parametr"], as_index=False).agg(agg_func)
        df.rename(columns={"nomenklatura_nm": "uniq_nomen"}, inplace=True)
        df = pd.melt(df, id_vars=["parametr"])
        return df

    elif metric_name == "prirost_weight":
        combined = pd.DataFrame()

        for lfl_col, comp_col in LFL_TO_COMP.items():
            if lfl_col not in df.columns or comp_col not in df.columns:
                logger.debug("Пропуск %s / %s — нет колонок", lfl_col, comp_col)
                continue

            logger.info("  → обработка %s → %s", lfl_col, comp_col)

            part = df.loc[df[lfl_col] == True].copy()  # noqa: E712
            part = part.dropna(subset=[comp_col])
            if part.empty:
                continue

            group_cols = group_by + [comp_col]
            part = part.groupby(group_cols, as_index=False).agg(agg_func)

            part["parametr"] = part[comp_col]
            part = part.drop(columns=[comp_col])

            combined = pd.concat([combined, part], axis=0, ignore_index=True)

        if combined.empty:
            logger.warning("⚠️ После фильтрации LFL для '%s' данных нет", metric_name)
            return pd.DataFrame(columns=ALL_COLUMNS)

        combined = combined.melt(
            id_vars=["param_1", "param_2","param_3", "param_4", "parametr"],
            var_name="variable",
            value_name="value",
        )

        return combined[INSERT_COLUMNS]


# ---------------------------------------------------------------------------
# Загрузка в staging
# ---------------------------------------------------------------------------
def _insert_df_to_staging(df: pd.DataFrame) -> int:
    if df.empty:
        return 0

    records = [
        tuple(None if pd.isna(v) else v for v in row)
        for row in df[INSERT_COLUMNS].itertuples(index=False, name=None)
    ]

    hook = PostgresHook(postgres_conn_id="postgres_conn")
    conn = hook.get_conn()
    total_loaded = 0
    try:
        with conn.cursor() as cur:
            batch_size = 1000
            for i in range(0, len(records), batch_size):
                cur.executemany(INSERT_SQL, records[i : i + batch_size])
                total_loaded += len(records[i : i + batch_size])
        conn.commit()
    except Exception:
        conn.rollback()
        logger.exception("❌ Ошибка вставки в staging")
        raise
    finally:
        conn.close()
    return total_loaded


# ---------------------------------------------------------------------------
# Task-функции
# ---------------------------------------------------------------------------
def ensure_tables() -> None:
    """Создаёт основную таблицу и staging (если их нет)."""
    _execute(CREATE_TABLE_SQL)
    _execute(CREATE_STAGING_SQL)
    logger.info("✅ Таблицы готовы: %s, %s", TARGET_TABLE, STAGING_TABLE)


def truncate_staging() -> None:
    """Чистит staging перед загрузкой."""
    _execute(f"TRUNCATE TABLE {STAGING_TABLE} RESTART IDENTITY")
    logger.info("🧹 Staging %s очищен", STAGING_TABLE)


def load_to_staging(**context) -> int:
    """Прогоняет все метрики и грузит их в staging. Возвращает число строк."""
    total_rows = 0
    for metric_name, params in DICT_OF_METRICS.items():
        try:
            logger.info("=" * 60)
            logger.info("📅 Обработка метрики: %s", metric_name)
            logger.info("=" * 60)

            result_df = process_params(metric_name, params)
            for col in NUMERIC_COLUMNS:
                result_df[col] = pd.to_numeric(result_df[col], errors="coerce").fillna(
                    0
                )

            result_df = result_df.dropna(subset=["parametr", "variable"])
            result_df["parametr"] = result_df["parametr"].astype(str)
            result_df["variable"] = result_df["variable"].astype(str)

            for col in NULLABLE_COLUMNS:
                if col in result_df.columns:
                    result_df[col] = result_df[col].where(
                        pd.notnull(result_df[col]), None
                    )

            result_df["load_dt"] = datetime.now()

            if result_df.empty:
                logger.warning("⚠️ '%s' — пустой результат", metric_name)
                continue

            rows = _insert_df_to_staging(result_df)
            total_rows += rows
            logger.info("  ✅ '%s' → %d строк в staging", metric_name, rows)

        except Exception:
            logger.exception("❌ Ошибка при обработке '%s'", metric_name)

    logger.info("=" * 60)
    logger.info("📊 ИТОГО в staging: %d строк", total_rows)
    logger.info("=" * 60)

    if total_rows == 0:
        raise ValueError("В staging не загружено ни одной строки — своп отменён")

    return total_rows


def swap_tables() -> None:
    """
    Атомарно заменяет данные основной таблицы данными из staging.
    Всё выполняется в одной транзакции.
    """
    logger.info("🔄 Своп %s → %s", STAGING_TABLE, TARGET_TABLE)

    hook = PostgresHook(postgres_conn_id="postgres_conn")
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {TARGET_TABLE} RESTART IDENTITY")
            cur.execute(f"""
                INSERT INTO {TARGET_TABLE}
                    (param_1, param_2, parametr, variable, value, load_dt, updated_dt)
                SELECT param_1, param_2, parametr, variable, value, load_dt, CURRENT_TIMESTAMP
                FROM {STAGING_TABLE}
            """)
            inserted = cur.rowcount
        conn.commit()
        logger.info("✅ Своп завершён. В %s вставлено %d строк", TARGET_TABLE, inserted)
    except Exception:
        conn.rollback()
        logger.exception("❌ Ошибка свопа — основная таблица не изменена")
        raise
    finally:
        conn.close()


def cleanup_staging() -> None:
    """Опционально: чистит staging после успешного свопа."""
    _execute(f"DROP TABLE {STAGING_TABLE} ")
    logger.info("🧹 Staging %s очищен после свопа", STAGING_TABLE)


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
default_args = {
    "owner": "adm",
    "depends_on_past": False,
    "start_date": datetime(2026, 11, 23),
    "email_on_failure": True,
    "email_on_retry": False,
    "email": ["xttbevr@gmail.com"],
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="health_metrics_grouped",
    default_args=default_args,
    description="Загрузка health_metrics_grouped через staging",
    schedule_interval=None,
    catchup=False,
    tags=["health_metrics", "etl", "aggregation"],
    max_active_runs=1,
    doc_md="""
    ### DAG загрузки health_metrics_grouped

    Схема: **staging → атомарный своп**

    1. `ensure_tables` — создаёт main и staging.
    2. `truncate_staging` — чистит staging.
    3. `load_to_staging` — прогоняет метрики и грузит в staging.
    4. `swap_tables` — атомарно `TRUNCATE main` + `INSERT FROM staging`.
    5. `cleanup_staging` — чистит staging после свопа.

    Основная таблица недоступна только на время `swap_tables` (доли секунды),
    а не на всё время ETL.
    """,
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    t_ensure = PythonOperator(
        task_id="ensure_tables",
        python_callable=ensure_tables,
    )

    t_trunc_stg = PythonOperator(
        task_id="truncate_staging",
        python_callable=truncate_staging,
    )

    t_load = PythonOperator(
        task_id="load_to_staging",
        python_callable=load_to_staging,
    )

    t_swap = PythonOperator(
        task_id="swap_tables",
        python_callable=swap_tables,
    )

    t_cleanup = PythonOperator(
        task_id="cleanup_staging",
        python_callable=cleanup_staging,
    )

    start >> t_ensure >> t_trunc_stg >> t_load >> t_swap >> t_cleanup >> end
