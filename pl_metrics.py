""" """

from datetime import datetime, timedelta
import logging

import pandas as pd
import numpy as np
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.exceptions import AirflowException
import pendulum

local_tz = pendulum.timezone('Asia/Novosibirsk')


default_args = {
    "owner": "adm",
    "depends_on_past": False,
    "start_date": pendulum.datetime(2026, 12, 14, tz=local_tz),
    # 'email_on_failure': True,
    # 'email_on_retry': False,
    # 'email': ['xttbevr@gmail.com'],
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
    "catchup": False,
}

dag = DAG(
    dag_id="pl_metrics",
    default_args=default_args,
    description="Сбор доходов для PL",
    schedule='0 8 * * * ',  # Только ручной запуск
    tags=["pl", "dwh_serving"],
    max_active_runs=1,
    doc_md="""
    ### DAG загрузки всех метрик для PL.
    """,
)

# ---  создания  таблицы (один оператор за раз) ---
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS dwh_serving.pl_metrics_py (
    id SERIAL PRIMARY KEY,
    dtm DATE NOT NULL,
    summa DECIMAL(18, 3) DEFAULT 0,
    biznes_yunit_nm VARCHAR(255) NOT NULL,
    podrazdelenie_nm VARCHAR(255) ,
    vid VARCHAR(255) NOT NULL,
    row_type VARCHAR(255) NOT NULL,
    gruppa_nm VARCHAR(255) ,
    podgruppa_nm VARCHAR(255) ,
    statya_nm VARCHAR(255) ,
    dop_param VARCHAR(255) ,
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
    "dtm",
    "summa",
    "biznes_yunit_nm",
    "podrazdelenie_nm",
    "vid",
    "row_type",
    "gruppa_nm",
    "podgruppa_nm",
    "statya_nm",
    "dop_param",
]

# Колонки, которые обязаны быть NOT NULL в df (пустые строки недопустимы)
NOT_NULL_COLUMNS = [
    "dtm",
    "biznes_yunit_nm",
]

NUMERIC_COLUMNS = ["summa"]

PARAMS_DCT = {
    "dohodi_zavod": {
        "query": """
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
        "vid": "ДОХОДЫ",
        "rename_cols": None,
        "row_type": "",
    },
    "rashodi": {
        "query": """
           SELECT
                date_trunc('month', period_dt)::date AS dtm,
                statya_byudzheta_nm AS statya_nm,
                statya_byudzheta_gruppa_nm AS gruppa_nm,
                statya_byudzheta_podgruppa_nm AS podgruppa_nm,
                coalesce(replace(biznes_yunit_dlya_pechati_nm,'QSR и СТМ продажи','QSR и СТМ'),'Не определено') AS biznes_yunit_nm,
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
        "rename_cols": None,
        "vid": "ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ",
        "dropna_cols": [],
    },
    "dohodi_cv": {
        "query": f"""          SELECT
              date_trunc('month', h.period_dt)::date AS dtm,cluster as biznes_yunit_nm,'нет' as podrazdelenie_nm,
                SUM(h.vyruchka_amt) AS summa
            FROM dwh_dm.cd_health_metrics_py AS h
                            WHERE cluster in ('LAV-company','QSR и СТМ','GOURMIX HoReCa','Коммерция и Маркетинг') 
                            group by dtm,cluster,podrazdelenie_nm  """,
        "rename_cols": None,
        "vid": "ДОХОДЫ",
        "dropna_cols": [],
    },
    "sebes_cv": {
        "query": f""" SELECT t1.dtm,
       t1.vyruchka_amt,
       t1.sebestoimost_materialnaya_amt,
       t1.sebestoimost_proizv_amt,
       (t1.vyruchka_amt - t1.sebestoimost_materialnaya_amt) AS bm,
       (t1.vyruchka_amt - t1.sebestoimost_materialnaya_amt - t1.sebestoimost_proizv_amt) AS mm,
       t1.kanal_sbyta_nm,
       t1.napravlenie_nm,
       t1.bz_unit,
       t1.zavod_nm,
       t1.marka_nm,
       t2.vid_productsii,
       t2.centr_masterstva,
       t3.marj_pribil,  t3.wow_company_prc,  t3.eco_spise_prc,  t3.brand_prc
FROM (
    SELECT SUM(vyruchka_amt)                    AS vyruchka_amt,
           SUM(sebestoimost_materialnaya_amt)   AS sebestoimost_materialnaya_amt,
           SUM(sebestoimost_proizv_amt)         AS sebestoimost_proizv_amt,
           kanal_sbyta_nm,
           napravlenie_nm,
           cluster                              AS bz_unit,
           zavod_nm,
           marka_nm,
           date_trunc('month', period_dt)::date AS dtm
    FROM dwh_dm.cd_health_metrics_py
    WHERE period_dt >= '2026-01-01'::date
    GROUP BY kanal_sbyta_nm, napravlenie_nm, cluster, zavod_nm, dtm,marka_nm
) AS t1
LEFT JOIN (
    SELECT vid_productsii, zavod_nm, centr_masterstva
    FROM dwh_v_dds.ref_pl_vid_productsii_po_cm
) AS t2
    ON t1.zavod_nm = t2.zavod_nm
LEFT JOIN (
    SELECT vid_productsii, marj_pribil, wow_company_prc, eco_spise_prc, brand_prc, biznes_unit, valid_from, valid_to
FROM dwh_v_dds.ref_pl_pravila_raspred_bu
) AS t3
    ON t3.vid_productsii = t2.vid_productsii
   AND t3.biznes_unit    = t1.bz_unit
   AND t1.dtm >= t3.valid_from
   AND t1.dtm <  (t3.valid_to::date + INTERVAL '1 day') """,
        "rename_cols": None,
        "dropna_cols": [],
    },
    "dohodi_iz_bdr": {
        "query": f"""  select date_trunc('month',cb.period_dt )::date as dtm,coalesce(replace(biznes_yunit_dlya_pechati_nm,'QSR и СТМ продажи','QSR и СТМ'),'Не определено') AS biznes_yunit_nm,SPLIT_PART(dokument_nm,' ',1) as doc,statya_byudzheta_nm,
SUM(summa_amt) as summa
from dwh_v_dm.cd_bdr cb  
where  statya_byudzheta_nm in('Валовая прибыль (прочие заказы)', 'Валовая прибыль (СиМ на Виртекс)','ВРЧ.АГВ Агентское вознаграждение за услуги','Валовая прибыль (OEM под заказ)' )
group by dtm,doc,biznes_yunit_nm,statya_byudzheta_nm  """,
        "rename_cols": None,
        "vid": "ДОХОДЫ",
        "dropna_cols": [],
    },
    "vozmesheniy_nds": {
        "query": f"""        select SUM(summa_nds_amt) as summa,date_trunc('month',period_dt )::date as dtm,cluster as biznes_yunit_nm
    FROM dwh_dm.cd_health_metrics_py  where cluster is not null and cluster not in ('Привлеченный ассортимент','ПРОЧИЕ ДОХОДЫ')  group by dtm,cluster """,
        "rename_cols": None,
        "vid": "ВОЗМЕЩЕННЫЙ НДС",
        "dropna_cols": [],
    },
    "sklady_hranenie": {
        "query": f""" WITH agg AS (
    SELECT
        date_trunc('month', period_dt)::date AS dtm,
        gruppa,
        podgruppa,
        tsentrmasterstva,
        COALESCE(
            REPLACE(biznesyunit, 'QSR и СТМ продажи', 'QSR и СТМ'),
            'Не определено'
        ) AS biznesyunit,
        SUM(summa_amt) AS summa
    FROM dwh_v_dds.sklady
    GROUP BY 1, 2, 3, 4, 5
)
SELECT
    dtm,
    'ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ' AS vid,
    summa,
    gruppa          AS gruppa_nm,
    podgruppa       AS podgruppa_nm,
    tsentrmasterstva AS statya_nm,
    biznesyunit     AS biznes_yunit_nm
FROM agg
UNION ALL
SELECT
    dtm,
    'ДОХОДЫ' AS vid,
    summa,
    gruppa          AS gruppa_nm,
    podgruppa       AS podgruppa_nm,
    biznesyunit     AS statya_nm,          
    tsentrmasterstva AS biznes_yunit_nm  
FROM agg
ORDER BY dtm, vid, gruppa_nm, biznes_yunit_nm, statya_nm, podgruppa_nm;""",
        "rename_cols": None,
        "vid": "ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ",
        "dropna_cols": [],
    },
    "projects_nalog_bdr": {
        "query": f""" select date_trunc('month',period_dt )::date as dtm,biznes_yunit_dlya_pechati_nm as  biznes_yunit_nm  ,
    statya_byudzheta_gruppa_nm as vid ,statya_byudzheta_podgruppa_nm as gruppa_nm,SUM(summa_amt) as summa
from dwh_v_dm.cd_bdr cb    
where  statya_byudzheta_gruppa_nm = 'РАСХОДЫ НА ПРОЕКТЫ'   and biznes_yunit_dlya_pechati_nm is not NULL
group by  dtm, biznes_yunit_dlya_pechati_nm ,statya_byudzheta_gruppa_nm,statya_byudzheta_podgruppa_nm """,
        "rename_cols": None,
        "vid": 'РАСХОДЫ НА ПРОЕКТЫ',
        "dropna_cols": [],
    },
    "rashodi_drugih": {
        "query": f"""  select t24.biznes_unit_nm_2,
       t1.dtm,
       'РАСХОДЫ НА ДРУГИЕ БИЗНЕС-ЮНИТЫ' as gruppa_nm,
       t23.centr                          as podgruppa_nm,
       t23.biznes_unit_nm                 as biznes_yunit_nm,
       t1.statya_byudzheta_podgruppa_nm,
       t1.summa * t23.value               as summa
from (
    select date_trunc('month', period_dt)::date as dtm,
           coalesce(replace(biznes_yunit_dlya_pechati_nm, 'QSR и СТМ продажи', 'QSR и СТМ'),
                    'Не определено')            as biznes_yunit_dlya_pechati_nm,
           statya_byudzheta_podgruppa_nm,
           sum(summa_amt)                       as summa
    from dwh_v_dm.cd_bdr
    where period_dt::date >= '2026-01-01'::date
    group by date_trunc('month', period_dt)::date,
             biznes_yunit_dlya_pechati_nm,
             statya_byudzheta_podgruppa_nm
) as t1
join (
    select centr_nm as centr, biznes_yunit_nm as biznes_unit_nm, dtm, value
    from dwh_v_dds.ref_pl_raspredelenie_drugih
    where princip_raspredeleniya = 'Доля'
) as t23
    on t1.biznes_yunit_dlya_pechati_nm = t23.centr
   and t1.dtm = t23.dtm
left join (
    select centr_nm as centr_2, biznes_yunit_nm as biznes_unit_nm_2, dtm
    from dwh_v_dds.ref_pl_raspredelenie_drugih
    where princip_raspredeleniya = 'Доля'
) as t24
    on t23.biznes_unit_nm = t24.centr_2
   and t1.dtm = t24.dtm
order by t1.dtm, t1.biznes_yunit_dlya_pechati_nm, t1.statya_byudzheta_podgruppa_nm  """,
        "rename_cols": None,
        "vid": "ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ",
        "dropna_cols": [],
    },
    "rashodi_drugih_summa": {
        "query": f"""  SELECT centr_nm as podgruppa_nm, biznes_yunit_nm as biznes_yunit_nm , 'РАСХОДЫ НА ДРУГИЕ БИЗНЕС-ЮНИТЫ' as gruppa_nm,dtm, value as summa
FROM dwh_v_dds.ref_pl_raspredelenie_drugih where princip_raspredeleniya ='Сумма'  """,
        "rename_cols": None,
        "vid": "ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ",
        "dropna_cols": [],
    },
}

# where date_trunc('month',period_dt )='2026-01-01'


def calculated_another_bu(df):
    print(df)
    lst_centrov = df["podgruppa_nm"].drop_duplicates().to_list()
    df_centrs = df.copy(deep=True)
    df_centrs = df_centrs.loc[df_centrs["biznes_yunit_nm"].isin(lst_centrov)]
    df_centrs = df_centrs.loc[df_centrs["biznes_yunit_nm"] == "Закупки НСК"]
    df_centrs.rename(
        columns={
            "podgruppa_nm": "dop_param",
            "biznes_yunit_nm": "podgruppa_nm",
            "biznes_unit_nm_2": "biznes_yunit_nm",
        },
        inplace=True,
    )

    df = pd.concat([df, df_centrs], axis=0)
    df["vid"] = "ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ"
    return df


def obrabotat_cv_sebes(df) -> pd.DataFrame:
    base_df = pd.DataFrame(columns=[ALL_COLUMNS])

    df["sebestoimost_proizv_amt"] = np.where(
        df["bz_unit"] == "WOW-company",
        df["vyruchka_amt"] - df["sebestoimost_materialnaya_amt"],
        df["sebestoimost_proizv_amt"],
    )
    df["Большая МП"] = df["vyruchka_amt"] - df["sebestoimost_materialnaya_amt"]
    df["Маленькая МП"] = df["Большая МП"] - df["sebestoimost_proizv_amt"]
    df["wow_marj"] = (
        np.where(
            df["marj_pribil"] == "Маленькая МП", df["Маленькая МП"], df["Большая МП"]
        )
        * df["wow_company_prc"]
    )
    df["eco_marj"] = (
        np.where(
            df["marj_pribil"] == "Маленькая МП", df["Маленькая МП"], df["Большая МП"]
        )
        * df["eco_spise_prc"]
    )
    df["bu"] = (
        np.where(
            df["marj_pribil"] == "Маленькая МП", df["Маленькая МП"], df["Большая МП"]
        )
        * df["brand_prc"]
    )
    df_dohodi_wow_sebes = df.copy(deep=True)  # Копируем заранее до лока
    df = df.loc[df["bz_unit"] != "Привлеченный ассортимент"]
    df = df.loc[df["bz_unit"] != "ПРОЧИЕ ДОХОДЫ"]
    # ------------------------------Себестоимость БЮ ------------------------------------------------------
    # Себестоимость материальная и себестоимость производственная, % WOW-company от маленькой маржинальной прибыли/ Доля дохода Эко-Спайса
    df_grouped = df.copy(deep=True)
    df_grouped = df_grouped.loc[
        df_grouped["bz_unit"].isin(
            ["LAV-company", "Коммерция и Маркетинг", "QSR и СТМ", "GOURMIX HoReCa"]
        )
    ]
    df_grouped["sebes"] = (
        df_grouped["sebestoimost_proizv_amt"]
        + df_grouped["sebestoimost_materialnaya_amt"]
        + df_grouped["eco_marj"]
        + df_grouped["wow_marj"]
    )
    df_grouped = df_grouped.groupby(
        ["dtm", "bz_unit", "napravlenie_nm", "vid_productsii", "marka_nm"],
        as_index=False,
    ).agg({"sebes": "sum"})
    df_grouped.rename(
        columns={
            "bz_unit": "biznes_yunit_nm",
            "sebes": "summa",
            "napravlenie_nm": "podgruppa_nm",
            "vid_productsii": "statya_nm",
            "marka_nm": "dop_param",
        },
        inplace=True,
    )
    df_grouped["vid"] = "СЕБЕСТОИМОСТЬ"
    df_grouped["gruppa_nm"] = (
        "Себестоимость материальная и себестоимость производственная, % WOW-company от маленькой маржинальной прибыли/ Доля дохода Эко-Спайс"
    )

    # -------------------------------Себестоимость ЭКО-СПАЙС ---------------------------------------------
    # Себестоимость материальная от продажи OEM продукции (B2c OEM B2B OEM)
    df_sebes_eco = df.copy(deep=True)
    df_sebes_eco = df_sebes_eco.loc[df_sebes_eco["zavod_nm"] == "OEM без завода"]
    df_sebes_eco = df_sebes_eco.groupby(["dtm", "napravlenie_nm"], as_index=False).agg(
        {"sebestoimost_materialnaya_amt": "sum"}
    )
    df_sebes_eco["biznes_yunit_nm"] = "Эко-Спайс"
    df_sebes_eco.rename(
        columns={
            "sebestoimost_materialnaya_amt": "summa",
            "napravlenie_nm": "podgruppa_nm",
        },
        inplace=True,
    )
    df_sebes_eco["vid"] = "СЕБЕСТОИМОСТЬ"
    df_sebes_eco["gruppa_nm"] = (
        "Себестоимость материальная от продажи OEM продукции (B2c OEM B2B OEM)"
    )
    # -------------------------------Себестоимость WOW Company ---------------------------------------------
    # Себестоимость материальная и себестоимость производственная и еще раз себестоимость производственная по товарам LAV-company (по Бердским площадкам)
    df_sebes_wow = df.copy(deep=True)
    df_sebes_wow = df_sebes_wow.loc[
        df_sebes_wow["vid_productsii"].isin(["СП", "Вителла"])
    ]
    df_sebes_wow["summa"] = (
        df_sebes_wow["sebestoimost_materialnaya_amt"]
        + df_sebes_wow["sebestoimost_proizv_amt"]
        + np.where(
            (df_sebes_wow["vid_productsii"] == "СП")
            & (df_sebes_wow["bz_unit"] == "LAV-company"),
            df_sebes_wow["sebestoimost_proizv_amt"],
            0,
        )
    )
    df_sebes_wow = df_sebes_wow.groupby(["dtm", "bz_unit"], as_index=False).agg(
        {"summa": "sum"}
    )
    df_sebes_wow["biznes_yunit_nm"] = "WOW-company"
    df_sebes_wow.rename(columns={"bz_unit": "podgruppa_nm"}, inplace=True)
    df_sebes_wow["vid"] = "СЕБЕСТОИМОСТЬ"
    df_sebes_wow["gruppa_nm"] = (
        "Себестоимость материальная и себестоимость производственная+LAV-company (по Бердским площадкам)"
    )

    # -------------------------------ДОХОДЫ ЭКО-СПАЙС и WOW Company по процентам ---------------------------------------------
    # Себестоимость материальная и % от маленькой маржинальной прибыли(B2c OEM B2B OEM)
    # -Доля WOW-company (% от любой маржинальной прибыли)
    df_dohodi_eco_wow = df.copy(deep=True)
    df_dohodi_eco_wow = df_dohodi_eco_wow.groupby(
        ["dtm", "bz_unit"], as_index=False
    ).agg({"wow_marj": "sum", "eco_marj": "sum"})
    df_dohodi_eco_wow = pd.melt(df_dohodi_eco_wow, id_vars=["dtm", "bz_unit"])
    df_dohodi_eco_wow["biznes_yunit_nm"] = np.where(
        df_dohodi_eco_wow["variable"] == "wow_marj", "WOW-company", "Эко-Спайс"
    )
    df_dohodi_eco_wow.rename(
        columns={"value": "summa", "bz_unit": "podgruppa_nm"}, inplace=True
    )
    df_dohodi_eco_wow["gruppa_nm"] = "% от любой маржинальной прибыли"
    df_dohodi_eco_wow.drop(columns=["variable"], inplace=True)
    df_dohodi_eco_wow["vid"] = "ДОХОДЫ"

    # -Сумма себестоимости (материальная и производственная) WOW Company для доходов
    # Копируем заранее до лока вверху
    df_dohodi_wow_sebes = df_dohodi_wow_sebes.loc[
        df_dohodi_wow_sebes["vid_productsii"].isin(["СП", "Товары VF"])
    ]
    df_dohodi_wow_sebes = df_dohodi_wow_sebes.groupby(
        ["dtm", "napravlenie_nm", "marka_nm", "vid_productsii"], as_index=False
    ).agg({"sebestoimost_materialnaya_amt": "sum", "sebestoimost_proizv_amt": "sum"})
    df_dohodi_wow_sebes["summa"] = (
        df_dohodi_wow_sebes["sebestoimost_materialnaya_amt"]
        + df_dohodi_wow_sebes["sebestoimost_proizv_amt"]
    )
    df_dohodi_wow_sebes["biznes_yunit_nm"] = "WOW-company"
    df_dohodi_wow_sebes.rename(
        columns={
            "napravlenie_nm": "podgruppa_nm",
            "marka_nm": "statya_nm",
            "vid_productsii": "dop_param",
        },
        inplace=True,
    )
    df_dohodi_wow_sebes["gruppa_nm"] = (
        "Сумма себестоимости (материальная и производственная)"
    )
    df_dohodi_wow_sebes.drop(
        columns=["sebestoimost_materialnaya_amt", "sebestoimost_proizv_amt"],
        inplace=True,
    )
    df_dohodi_wow_sebes["vid"] = "ДОХОДЫ"
    # -Сумма себестоимости (материальная ЭКО-СПАЙС из  df_sebes_eco
    df_dohodi_eco_from_sebes = df_sebes_eco.copy(deep=True)
    df_dohodi_eco_from_sebes["vid"] = "ДОХОДЫ"
    df_dohodi_eco_from_sebes["gruppa_nm"] = "Себестоимость материальная"

    # -----------------------------------------Объёединенеие---------------------------------------------
    base_df = pd.concat(
        [
            df_grouped,
            df_dohodi_eco_wow,
            df_sebes_eco,
            df_dohodi_wow_sebes,
            df_dohodi_eco_from_sebes,
            df_sebes_wow,
        ]
    )

    return base_df


def bdr_dohodi(df):
    # -Валовая прибыль от продажи сырья (статья в ERP "Валовая прибыль (прочие заказы)") -'WOW-company'
    # -Валовая прибыль от Агентского вознаграждения за услуги (доставка оборудования) - статья в ERP "ВРЧ.АГВ Агентское вознаграждение за услуги"
    # -Валовая прибыль от продажи на Виртекс сырья и материалов для производства продукции - статья в ERP "Валовая прибыль (СиМ на Виртекс)"
    choses = [
        df["statya_byudzheta_nm"] == "Валовая прибыль (прочие заказы)",
        df["statya_byudzheta_nm"] == "Валовая прибыль (СиМ на Виртекс)",
        df["statya_byudzheta_nm"] == "ВРЧ.АГВ Агентское вознаграждение за услуги",
        df["statya_byudzheta_nm"] == "Валовая прибыль (OEM под заказ)",
    ]
    select = ["WOW-company", "Эко-Спайс", "Эко-Спайс", "Эко-Спайс"]
    df["biznes_yunit_nm"] = np.select(choses, select, "Нет данных")
    df["vid"] = "ДОХОДЫ"
    df.rename(
        columns={
            "statya_byudzheta_nm": "gruppa_nm",
            "biznes_yunit_dlya_pechati_nm": "podgruppa_nm",
            "doc": "statya_nm",
        },
        inplace=True,
    )
    return df


def process_part(name_part, part_params, **context):
    logging.info("🔄 Начинаем обработку %s...", name_part)
    pg_hook = PostgresHook(postgres_conn_id="postgres_conn")
    query = part_params.get("query")
    rename_cols = part_params.get("rename_cols")
    vid = part_params.get("vid", None)

    try:
        logging.info("📊 Извлекаем данные за %s...", name_part)
        df = pg_hook.get_pandas_df(query)
    except Exception as e:
        logging.error("Ошибка извлечения %s: %s", name_part, str(e)[:500])
        raise AirflowException(f"Ошибка извлечения {name_part}: {e}")

    if df.empty:
        logging.warning("⚠️ Данные за %s не найдены", name_part)
        raise AirflowException(f"Нет данных за {name_part}")
    if name_part == "sebes_cv":
        df = obrabotat_cv_sebes(df=df)

    elif name_part == "dohodi_iz_bdr":
        df = bdr_dohodi(df=df)
    elif name_part == "rashodi_drugih":
        df = calculated_another_bu(df=df)

    logging.info("✅ Извлечено %d записей за %s", len(df), name_part)
    if vid is not None and "vid" not in df.columns:
        df["vid"] = vid
    df["row_type"] = name_part
    if rename_cols:
        df.rename(columns=rename_cols, inplace=True)

    # Добиваем недостающие колонки пустыми значениями
    cols_lost = [c for c in ALL_COLUMNS if c not in df.columns]
    if cols_lost:
        logging.info(
            "Не хватает колонок в %s, будут созданы пустые: %s",
            name_part,
            ", ".join(cols_lost),
        )
        for col in cols_lost:
            df[col] = ""

    # Удаляем лишние колонки
    cols_not_need = [c for c in df.columns if c not in ALL_COLUMNS]
    if cols_not_need:
        logging.info(
            "Лишние колонки в %s, будут удалены: %s",
            name_part,
            ", ".join(cols_not_need),
        )
        df.drop(columns=cols_not_need, inplace=True)

    # Приводим порядок колонок к ALL_COLUMNS
    df = df[ALL_COLUMNS]

    # Приводим числовые колонки
    for col in NUMERIC_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    # Валидация NOT NULL
    for col in NOT_NULL_COLUMNS:
        if col in df.columns:
            bad = df[col].isna() | (df[col].astype(str).str.strip() == "")
            if bad.any():
                logging.warning(
                    "В %s колонка %s содержит %d пустых значений",
                    name_part,
                    col,
                    int(bad.sum()),
                )

    return df


def load_df(df):
    if df is None or df.empty:
        # Страховка: сюда не должны попадать с пустым df
        raise AirflowException(
            "load_df вызван с пустым DataFrame — таблица не изменена"
        )

    pg_hook = PostgresHook(postgres_conn_id="postgres_conn")
    connection = pg_hook.get_conn()
    cursor = connection.cursor()
    total_loaded = 0

    insert_columns = [c for c in ALL_COLUMNS if c != "id"]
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
            batch = records[i : i + batch_size]
            cursor.executemany(insert_query, batch)
            total_loaded += len(batch)

        connection.commit()
        logging.info(
            "✅ Успешно загружено %d записей (таблица перезаписана).", total_loaded
        )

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


def calculated_metrics(df):
    
####Получаем БЮ ЦЭ и ЦВ
    query_cv_ce = f""" select biznes_yunit_nm
            from dwh_v_dds.ref_spr_centr_bu
            where centr_nm in ('Центр мастерства','Центр волшебства') """
    pg_hook = PostgresHook(postgres_conn_id="postgres_conn")
    try:
        logging.info("📊 Извлекаем данные бю по ЦЕНТРАМ")
        df_ce = pg_hook.get_pandas_df(query_cv_ce)
    except Exception as e:
        logging.error("Ошибка извлечения бю по ЦЕНТРАМ", str(e)[:500])
        raise AirflowException(f"Ошибка извлечения  бю по ЦЕНТРАМ : {e}")

    lst_cm_cv = df_ce["biznes_yunit_nm"].drop_duplicates().to_list()
        
        
    # ВАЛОВАЯ ПРИБЫЛЬ='ДОХОД'+'ВОЗМЕЩЕННЫЙ НДС'-'СЕБЕСТОИМОСТЬ'
    df_valov_pribil = df.copy(deep=True)

    df_valov_pribil = df_valov_pribil.loc[
        df_valov_pribil["vid"].isin(["ДОХОДЫ", "ВОЗМЕЩЕННЫЙ НДС", "СЕБЕСТОИМОСТЬ"])
    ]
    df_valov_pribil = df_valov_pribil.groupby(
        ["dtm", "vid", "biznes_yunit_nm"], as_index=False
    ).agg({"summa": "sum"})
    ####Операционная прибыль у ЦЭ если нет ДОХОДА то убрать.
    spisok_s_dohodom=df_valov_pribil.loc[(df_valov_pribil['vid']=='ДОХОДЫ')&(df_valov_pribil['summa']>=0),'biznes_yunit_nm'].drop_duplicates().to_list()
    logging.info(f'spisok_s_dohodom :{spisok_s_dohodom}')
    spisok_vseh=df['biznes_yunit_nm'].drop_duplicates().to_list()
    logging.info(f'spisok_vseh :{spisok_vseh}')
    spisok_ce_bez_dohoda=[x for x in spisok_vseh if x not in lst_cm_cv]#ОСтавляем только CЕ
    logging.info(f'ОСтавляем только CЕ  spisok_ce_bez_dohoda :{spisok_vseh}')
    spisok_ce_bez_dohoda=[x for x in spisok_ce_bez_dohoda if x not in spisok_s_dohodom]#Оставляем только без
    logging.info(f'ОСтавляем только CЕ  spisok_s_dohodom :{spisok_ce_bez_dohoda}')

    #####---------------------------------
    df_valov_pribil.rename(columns={"vid": "gruppa_nm"}, inplace=True)
    df_valov_pribil["summa"] = np.where(
        df_valov_pribil["gruppa_nm"] == "СЕБЕСТОИМОСТЬ",
        df_valov_pribil["summa"] * -1,
        df_valov_pribil["summa"],
    )
    df_valov_pribil["vid"] = "ВАЛОВАЯ ПРИБЫЛЬ"
    # "biznes_yunit_nm VARCHAR(255) NOT NULL,
    #     podrazdelenie_nm VARCHAR(255) ,
    #     vid VARCHAR(255) NOT NULL,
    #     row_type VARCHAR(255) NOT NULL,"
    # ОПЕРАЦИОННАЯ ПРИБЫЛЬ='ВАЛОВАЯ ПРИБЫЛЬ'-ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ
    df_oper_pribil = df.copy(deep=True)
    df_oper_pribil = df_oper_pribil.loc[
        df_oper_pribil["vid"] == "ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ"
    ]
    df_oper_pribil = df_oper_pribil.groupby(
        ["dtm", "vid", "biznes_yunit_nm"], as_index=False
    ).agg({"summa": "sum"})
    df_oper_pribil["summa"] = df_oper_pribil["summa"] * -1
    df_oper_pribil = pd.concat([df_oper_pribil, df_valov_pribil], axis=0)
    df_oper_pribil = df_oper_pribil[["dtm", "vid", "biznes_yunit_nm", "summa"]]
    df_oper_pribil.rename(columns={"vid": "gruppa_nm"}, inplace=True)
    logging.info(f'spisok_ce_bez_dohoda :{spisok_ce_bez_dohoda}')
    df_oper_pribil=df_oper_pribil.loc[~(df_oper_pribil['biznes_yunit_nm'].isin(spisok_ce_bez_dohoda))]
    df_oper_pribil["vid"] = "ОПЕРАЦИОННАЯ ПРИБЫЛЬ"
    ##---------------РАСХОДЫ НА НАЛОГИ И СБОРЫ

    df_nalogi_i_sbori = df_oper_pribil.copy(deep=True)
    df_nalogi_i_sbori = df_nalogi_i_sbori.loc[
        df_nalogi_i_sbori["biznes_yunit_nm"].isin(lst_cm_cv)
    ]
    df_nalogi_i_sbori = df_nalogi_i_sbori.groupby(
        ["dtm", "biznes_yunit_nm"], as_index=False
    ).agg({"summa": "sum"})

    df_nalogi_i_sbori["summa_dtm"] = (
    df_nalogi_i_sbori["summa"]
    .where(df_nalogi_i_sbori["summa"] > 0, 0)
    .groupby(df_nalogi_i_sbori["dtm"])
    .transform("sum")
)
    query_nalogi = f""" select sum(summa_amt)                              as nalog_amt,
           date_trunc('month', period_dt)::date        as dtm
    from dwh_dm.cd_bdr cb
    where statya_byudzheta_gruppa_nm = 'РАСХОДЫ НА НАЛОГИ И СБОРЫ'
      and biznes_yunit_dlya_pechati_nm is not null
    group by date_trunc('month', period_dt)::date """
    try:
        logging.info("📊 Извлекаем данные за %s... df_nalog")
        df_nalog = pg_hook.get_pandas_df(query_nalogi)
    except Exception as e:
        logging.error("Ошибка извлечения %s: %s", "df_nalog", str(e)[:500])
        raise AirflowException(f"Ошибка извлечения df_nalog : {e}")
    for df_c in [df_nalog,df_nalogi_i_sbori]:
        df_c['dtm']=pd.to_datetime(df_c['dtm'],errors='coerce')
    df_nalogi_i_sbori = pd.merge(df_nalogi_i_sbori, df_nalog, on=["dtm"], how="left")
    df_nalogi_i_sbori['nalog_amt'] = df_nalogi_i_sbori['nalog_amt'].fillna(0)
    df_nalogi_i_sbori['perc']=np.where(df_nalogi_i_sbori['summa']<=0,0,df_nalogi_i_sbori['summa']/df_nalogi_i_sbori['summa_dtm'])
    df_nalogi_i_sbori["nalog"] = (
        df_nalogi_i_sbori["perc"] * df_nalogi_i_sbori["nalog_amt"]
    )
    df_nalogi_i_sbori.drop(
        columns=["summa", "summa_dtm", "perc", "nalog_amt"], inplace=True
    )
    df_nalogi_i_sbori.rename(columns={"nalog": "summa"}, inplace=True)
    df_nalogi_i_sbori["vid"] = "РАСХОДЫ НА НАЛОГИ И СБОРЫ"
    df_nalogi_i_sbori["gruppa_nm"] = "РАСХОДЫ НА НАЛОГИ И СБОРЫ"
    #-------------------------------
    #РАСХОДЫЙ QA 
    df_rashodi_po_vipusku=df.copy(deep=True)
    df_rashodi_po_vipusku = df_rashodi_po_vipusku.loc[
            df_rashodi_po_vipusku["vid"] == "ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ"
        ]
    df_rashodi_po_vipusku=df_rashodi_po_vipusku.loc[~(df_rashodi_po_vipusku['gruppa_nm']=='РАСХОДЫ НА ДРУГИЕ БИЗНЕС-ЮНИТЫ')]
    query_rashodi_vypusk=f''' SELECT centr_nm as podgruppa_nm, biznes_yunit_nm , 'РАСХОДЫ НА ДРУГИЕ БИЗНЕС-ЮНИТЫ' as gruppa_nm,dtm, value as perc
FROM dwh_v_dds.ref_pl_raspredelenie_drugih where princip_raspredeleniya ='Выпуск'  '''
    df_rashodi_vypusk=pg_hook.get_pandas_df(query_rashodi_vypusk)
    centr_need=df_rashodi_vypusk['podgruppa_nm'].drop_duplicates().to_list()
    df_rashodi_po_vipusku=df_rashodi_po_vipusku.loc[df_rashodi_po_vipusku['biznes_yunit_nm'].isin(centr_need)]
    df_rashodi_po_vipusku = df_rashodi_po_vipusku.groupby(
            ["dtm", "vid","biznes_yunit_nm"], as_index=False
        ).agg({"summa": "sum"})
    df_rashodi_po_vipusku.rename(columns={'biznes_yunit_nm':'podgruppa_nm','summa':'summa_rashodov'},inplace=True)
    for df_c in [df_rashodi_po_vipusku,df_rashodi_vypusk]:
            df_c['dtm']=pd.to_datetime(df_c['dtm'],errors='coerce')
    df_rashodi_vypusk=pd.merge(df_rashodi_vypusk,df_rashodi_po_vipusku,on=['dtm','podgruppa_nm'],how='left')
    df_rashodi_vypusk['summa']=df_rashodi_vypusk['summa_rashodov']*df_rashodi_vypusk['perc']
    df_rashodi_vypusk.drop(columns=['summa_rashodov','perc'],inplace=True)
    df_rashodi_vypusk['gruppa_nm']='РАСХОДЫ НА ДРУГИЕ БИЗНЕС-ЮНИТЫ'
    #----------------------------------
    # ------------Обьединение
    df_calculated = pd.concat(
        [df_valov_pribil, df_oper_pribil, df_nalogi_i_sbori,df_rashodi_vypusk], axis=0
        )
    
    df_calculated["row_type"] = "calculated_metrics"
    
    del df_valov_pribil, df_oper_pribil, df_nalogi_i_sbori, df_ce, df_nalog,df_rashodi_vypusk
    return df_calculated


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
    df_calculated_metrics = calculated_metrics(result_df)
    ######ФоНД недвижимости -хотят видить доходы в прочие доходы , хотят видить как ДОХОД.
    cond=[(result_df['vid']=='ИТОГО ОПЕРАЦИОННЫЕ РАСХОДЫ')&(result_df['biznes_yunit_nm']=='Фонд Недвижимости')&(result_df['gruppa_nm']=='ПРОЧИЕ ДОХОДЫ')]
    result_df['vid']=np.select(cond,['ДОХОДЫ'],result_df['vid'])
    result_df = pd.concat([result_df, df_calculated_metrics], axis=0)
    logging.info("=" * 60)
    logging.info(
        "📊 МЕТРИКИ ГОТОВЫ, строк: %d, части: %s", len(result_df), parts_status
    )
    logging.info("=" * 60)

    load_df(result_df)
    return "Таблица pl_metrics_py перезаписана"


# --- Операторы ---
start = EmptyOperator(task_id="start", dag=dag)

create_table = PostgresOperator(
    task_id="create_table",
    postgres_conn_id="postgres_conn",
    sql=CREATE_TABLE_SQL,
    dag=dag,
)

create_indexes = PostgresOperator(
    task_id="create_indexes",
    postgres_conn_id="postgres_conn",
    sql=CREATE_INDEXES_SQL,
    split_statements=True,
    dag=dag,
)

add_comments = PostgresOperator(
    task_id="add_comments",
    postgres_conn_id="postgres_conn",
    sql=COMMENTS_SQL,
    split_statements=True,
    dag=dag,
)

process_all = PythonOperator(
    task_id="process_all_months",
    python_callable=process_all_months,
    dag=dag,
)

end = EmptyOperator(task_id="end", dag=dag)

# --- Последовательность ---
start >> create_table >> create_indexes >> add_comments >> process_all >> end
