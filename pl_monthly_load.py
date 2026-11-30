"""
DAG для загрузки всех месяцев 2026 года помесячно в одном запуске
Запрос: агрегированные данные по выручке из dwh_dm.cd_vyruchka_pl
Airflow 2.10+
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.operators.postgres_operator import PostgresOperator
import pandas as pd
import logging
import numpy as np
from io import StringIO

default_args = {
    'owner': 'adm',
    'depends_on_past': False,
    'start_date': datetime(2026, 8, 3),
    'email_on_failure': True,
    'email_on_retry': False,
    'email': ['xttbevr@gmail.com'],
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'catchup': False
}

dag = DAG(
    'pl_monthly_load',
    default_args=default_args,
    description='Загрузка всех месяцев 2026 года помесячно',
    schedule_interval=None,  # Только ручной запуск
    tags=['postgres', 'etl', 'aggregation', '2026', 'all_months'],
    max_active_runs=1,
    doc_md="""
    ### DAG загрузки всех месяцев 2026 года
    Загружает данные помесячно за весь 2026 год.
    При запуске загружает все 12 месяцев последовательно.
    """
)

# SQL для создания целевой таблицы
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS dwh_dm.cd_health_metrics_py (
    id SERIAL PRIMARY KEY,
    period_dt DATE NOT NULL,
    dokument_nm VARCHAR(255) NOT NULL,
    zakaz_klienta_uuid VARCHAR(255),
    partner_nm VARCHAR(255) NOT NULL,
    kanal_sbyta_nm VARCHAR(255) NOT NULL,
    kontragent_nm VARCHAR(255) NOT NULL,
    soglashenie_nm VARCHAR(255) NOT NULL,
    artikul_cd VARCHAR(255) NOT NULL,
    nomenklatura_nm VARCHAR(255) NOT NULL,
    nomenklatura_uuid VARCHAR(255),
    vid_nomenklatury_nm VARCHAR(255) NOT NULL,
    marka_nm VARCHAR(255) NOT NULL,
    napravlenie_nm VARCHAR(255) NOT NULL,
    biznes_yunit_nm VARCHAR(255),
    grtmc_desc VARCHAR(255) NOT NULL,
    ggrtmc_desc VARCHAR(255) NOT NULL,
    zavod_nm VARCHAR(255) NOT NULL,
    edinitsa_dlya_otchetov_nm VARCHAR(255) NOT NULL,
    menedzher_sogl VARCHAR(255) NOT NULL,
    biznes_region_sogl VARCHAR(255) NOT NULL,
    biznes_region_roditel_sogl VARCHAR(255) NOT NULL,
    sklad VARCHAR(255) NOT NULL,
    organizatsiya_nm VARCHAR(255),
    organizatsiya_uuid  VARCHAR(255),
    weight DECIMAL(15, 2) DEFAULT 0,
    kolichestvo_cnt DECIMAL(15, 2) DEFAULT 0,
    vyruchka_amt DECIMAL(15, 2) DEFAULT 0,
    sebestoimost_materialnaya_amt DECIMAL(15, 2) DEFAULT 0,
    sebestoimost_proizv_amt DECIMAL(15, 2) DEFAULT 0,
    sebestoimost_na_edinitsu_amt DECIMAL(15, 2) DEFAULT 0,
    p_sebestoimost_materialnaya_amt DECIMAL(15, 2) DEFAULT 0,
    summa_nds_amt DECIMAL(15, 2) DEFAULT 0,
    cluster VARCHAR(255),
    load_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_dt TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(dokument_nm, nomenklatura_nm, period_dt)
);

-- Создаем индексы для ускорения запросов
CREATE INDEX IF NOT EXISTS idx_health_metrics_period 
    ON dwh_dm.cd_health_metrics_py(period_dt);

CREATE INDEX IF NOT EXISTS idx_health_metrics_napravlenie 
    ON dwh_dm.cd_health_metrics_py(napravlenie_nm);

CREATE INDEX IF NOT EXISTS idx_health_metrics_cluster 
    ON dwh_dm.cd_health_metrics_py(cluster);

CREATE INDEX IF NOT EXISTS idx_health_metrics_load 
    ON dwh_dm.cd_health_metrics_py(load_dt);

-- Комментарии к таблице и колонкам
COMMENT ON TABLE dwh_dm.cd_health_metrics_py IS 'Агрегированные данные по выручке с кластеризацией';
COMMENT ON COLUMN dwh_dm.cd_health_metrics_py.period_dt IS 'Период (дата)';
COMMENT ON COLUMN dwh_dm.cd_health_metrics_py.vyruchka_amt IS 'Сумма выручки';
COMMENT ON COLUMN dwh_dm.cd_health_metrics_py.cluster IS 'Кластер продаж';
COMMENT ON COLUMN dwh_dm.cd_health_metrics_py.load_dt IS 'Дата и время загрузки';
COMMENT ON COLUMN dwh_dm.cd_health_metrics_py.updated_dt IS 'Дата и время последнего обновления';
"""

# SQL для удаления данных за конкретный месяц
DELETE_MONTH_SQL = """
DELETE FROM dwh_dm.cd_health_metrics_py 
WHERE EXTRACT(YEAR FROM period_dt) = %s 
  AND EXTRACT(MONTH FROM period_dt) = %s
"""

# Список колонок, которые должны быть NOT NULL в таблице
NOT_NULL_COLUMNS = [
    'period_dt', 'dokument_nm', 'partner_nm', 'kanal_sbyta_nm',
    'kontragent_nm', 'soglashenie_nm', 'artikul_cd', 'nomenklatura_nm',
    'vid_nomenklatury_nm', 'marka_nm', 'napravlenie_nm', 'grtmc_desc',
    'ggrtmc_desc', 'edinitsa_dlya_otchetov_nm',
    'menedzher_sogl', 'biznes_region_sogl', 'biznes_region_roditel_sogl',
    'sklad'
]

# Колонки, которые могут быть NULL
NULLABLE_COLUMNS = [
    'zakaz_klienta_uuid', 'nomenklatura_uuid', 'biznes_yunit_nm', 'cluster','organizatsiya_nm',
                'organizatsiya_uuid'
]

# Числовые колонки
NUMERIC_COLUMNS = [
    'weight', 'kolichestvo_cnt', 'vyruchka_amt',
    'sebestoimost_materialnaya_amt', 'sebestoimost_proizv_amt',
    'sebestoimost_na_edinitsu_amt', 'p_sebestoimost_materialnaya_amt',
    'summa_nds_amt'
]

# Все колонки для вставки
ALL_COLUMNS = [
    'period_dt', 'dokument_nm', 'zakaz_klienta_uuid', 'partner_nm',
    'kanal_sbyta_nm', 'kontragent_nm', 'soglashenie_nm', 'artikul_cd',
    'nomenklatura_nm', 'nomenklatura_uuid', 'vid_nomenklatury_nm',
    'marka_nm', 'napravlenie_nm', 'biznes_yunit_nm', 'grtmc_desc',
    'ggrtmc_desc', 'zavod_nm', 'edinitsa_dlya_otchetov_nm',
    'menedzher_sogl', 'biznes_region_sogl', 'biznes_region_roditel_sogl',
    'sklad','organizatsiya_nm',
                'organizatsiya_uuid', 'weight', 'kolichestvo_cnt', 'vyruchka_amt',
    'sebestoimost_materialnaya_amt', 'sebestoimost_proizv_amt',
    'sebestoimost_na_edinitsu_amt', 'p_sebestoimost_materialnaya_amt',
    'summa_nds_amt', 'cluster', 'load_dt'
]


def process_month(year, month, **context):
    """
    Обрабатывает один месяц: удаляет старые данные, загружает новые
    """
    logging.info(f"🔄 Начинаем обработку {year}-{month:02d}")

    # Определяем даты начала и конца месяца
    start_date = datetime(year, month, 1)
    if month == 12:
        end_date = datetime(year, 12, 31)
    else:
        end_date = datetime(year, month + 1, 1) - timedelta(days=1)

    pg_hook = PostgresHook(postgres_conn_id='postgres_conn')

    # 1. Удаляем старые данные за месяц
    logging.info(f"🗑️ Удаляем данные за {year}-{month:02d}...")
    connection = pg_hook.get_conn()
    cursor = connection.cursor()
    cursor.execute(DELETE_MONTH_SQL, (year, month))
    deleted_count = cursor.rowcount
    connection.commit()
    logging.info(f"✅ Удалено {deleted_count} записей за {year}-{month:02d}")

    # 2. Извлекаем данные
    query = f"""
        SELECT 
            period_dt,
            dokument_nm,
            t1.zakaz_klienta_uuid,
            partner_nm,
            kanal_sbyta_nm,
            kontragent_nm,
            soglashenie_nm,
            artikul_cd,
            nomenklatura_nm,
            t1.nomenklatura_uuid,
            vid_nomenklatury_nm,
            marka_nm,
            napravlenie_nm,
            biznes_yunit_nm,
            grtmc_desc,
            ggrtmc_desc,
            zavod_nm,
            edinitsa_dlya_otchetov_nm,
            menedzher_sogl,
            biznes_region_sogl,
            biznes_region_roditel_sogl,
            sklad,
            organizatsiya_nm,
                organizatsiya_uuid,
            weight,
            kolichestvo_cnt,
            vyruchka_amt,
            sebestoimost_materialnaya_amt,
            sebestoimost_proizv_amt,
            sebestoimost_na_edinitsu_amt,
            p_sebestoimost_materialnaya_amt,
            COALESCE(nds.summa_nds_amt, 0) as summa_nds_amt
        FROM (
            SELECT 
                period_dt,
                dokument_nm,
                zakaz_klienta_uuid,
                partner_nm,
                kanal_sbyta_nm,
                kontragent_nm,
                soglashenie_nm,
                artikul_cd,
                nomenklatura_nm,
                nomenklatura_uuid,
                vid_nomenklatury_nm,
                marka_nm,
                napravlenie_nm,
                biznes_yunit_nm,
                grtmc_desc,
                ggrtmc_desc,
                zavod_nm,
                edinitsa_dlya_otchetov_nm,
                menedzher_sogl,
                biznes_region_sogl,
                biznes_region_roditel_sogl,
                sklad,
                organizatsiya_nm,
                organizatsiya_uuid,
                SUM(kolichestvo_cnt * netto_amt) as weight,
                SUM(kolichestvo_cnt/vlozhimost_cnt) as kolichestvo_cnt,
                SUM(vyruchka_amt) as vyruchka_amt,
                SUM(sebestoimost_materialnaya_amt) as sebestoimost_materialnaya_amt,
                SUM(sebestoimost_proizv_amt) as sebestoimost_proizv_amt,
                SUM(sebestoimost_na_edinitsu_amt) as sebestoimost_na_edinitsu_amt,
                SUM(p_sebestoimost_materialnaya_amt) as p_sebestoimost_materialnaya_amt
            FROM dwh_dm.cd_vyruchka_pl 
            WHERE period_dt BETWEEN '{start_date.strftime('%Y-%m-%d')}' AND '{end_date.strftime('%Y-%m-%d')}'
                AND EXTRACT(YEAR FROM period_dt) = {year}
            GROUP BY 
                period_dt,
                dokument_nm,
                zakaz_klienta_uuid,
                partner_nm,
                kanal_sbyta_nm,
                kontragent_nm,
                soglashenie_nm,
                artikul_cd,
                nomenklatura_nm,
                nomenklatura_uuid,
                vid_nomenklatury_nm,
                marka_nm,
                napravlenie_nm,
                biznes_yunit_nm,
                grtmc_desc,
                ggrtmc_desc,
                zavod_nm,
                edinitsa_dlya_otchetov_nm,
                menedzher_sogl,
                biznes_region_sogl,
                biznes_region_roditel_sogl,
                sklad,organizatsiya_nm,organizatsiya_uuid
        ) as t1 
        LEFT JOIN (
            SELECT 
                nomenklatura_uuid,
                zakaz_klienta_uuid,
                summa_nds_amt
            FROM dwh_v_dds.vozmeshchaemyy_nds 
        ) as nds 
        ON t1.zakaz_klienta_uuid = nds.zakaz_klienta_uuid 
        AND t1.nomenklatura_uuid = nds.nomenklatura_uuid
    """

    logging.info(f"📊 Извлекаем данные за {start_date.strftime('%B %Y')}...")
    df = pg_hook.get_pandas_df(query)

    if df.empty:
        logging.warning(f"⚠️ Данные за {start_date.strftime('%B %Y')} не найдены")
        cursor.close()
        connection.close()
        return f"Нет данных за {year}-{month:02d}"

    logging.info(f"✅ Извлечено {len(df)} записей за {start_date.strftime('%B %Y')}")
    # 2.1.Убираем перепрод
    ''' !Исключаем продажи между Эко-Спайс и Виртекс (упр) – это organizatciya Эко-Спайс (упр) partner_nm Виртекс (упр).
!Исключаем продажи между Вителлой и Виртекс (упр) – это organizatciya ВИТЕЛЛА (упр) partner_nm Виртекс (упр).
!Исключаем продажи между Виртекс (упр) и Эко-Спайс – это organizatciya Виртекс (упр) partner_nm Эко-Спайс soglashenie_nm СИМ
 '''
    logging.info(f"✅ До лока перепрод {len(df)} записей за {start_date.strftime('%B %Y')}")
    # df = df.loc[
    #     np.logical_not(np.logical_and(df['organizatsiya_nm'] == 'Эко-спайс (упр)', df['partner_nm'] == 'Наше предприятие'))]
    # logging.info(f"✅ После лока Эко-Спайс (упр) {len(df)} записей за {start_date.strftime('%B %Y')}")

    df = df.loc[
        np.logical_not(np.logical_and(df['organizatsiya_nm'] == 'ВИТЕЛЛА (упр)', df['kontragent_nm'] == 'Виртекс (упр)'))]

    # logging.info(f"✅ После лока 'ВИТЕЛЛА (упр) {len(df)} записей за {start_date.strftime('%B %Y')}")
    # df = df.loc[
    #     np.logical_not(
    #         np.logical_and(df['organizatsiya_nm'] == 'Эко-спайс (упр)', df['kontragent_nm'] == 'Виртекс (упр)'))]

    # df = df.loc[
    #     np.logical_not(
    #         np.logical_and(df['organizatsiya_nm'] == 'Виртекс (упр)', (df['kontragent_nm'] == 'Эко-Спайс')))]

    # df = df.loc[
    #     np.logical_not(
    #         np.logical_and(df['organizatsiya_nm'] == 'Виртекс (упр)',
    #                        (df['partner_nm'] == 'Эко-Спайс') & (df['soglashenie_nm'] == 'СИМ')))]

    df = df.loc[
        np.logical_not(df['partner_nm'] == 'Работники пр-я')]
    logging.info(f"✅ После лока 'Работники пр-я {len(df)} записей за {start_date.strftime('%B %Y')}")


    # 3. Трансформация данных
    logging.info(f"🔄 Трансформируем данные...")

    # Преобразуем period_dt в datetime
    if 'period_dt' in df.columns:
        if df['period_dt'].dtype == 'object':
            df['period_dt'] = pd.to_datetime(df['period_dt'], errors='coerce')
        elif not pd.api.types.is_datetime64_any_dtype(df['period_dt']):
            df['period_dt'] = pd.to_datetime(df['period_dt'], errors='coerce')

        null_dates = df['period_dt'].isnull().sum()
        if null_dates > 0:
            logging.warning(f"{null_dates} записей имеют некорректную дату")
            df['period_dt'] = df['period_dt'].fillna(pd.Timestamp.now().normalize())

    # Приведение типов для числовых колонок
    for col in NUMERIC_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0)

    # Обработка NULL значений для NOT NULL колонок
    for col in NOT_NULL_COLUMNS:
        if col in df.columns and col != 'period_dt':
            df[col] = df[col].fillna('Нет данных')
            df[col] = df[col].replace(['', 'nan', 'None', 'NaN', 'null'], 'Нет данных')
            df[col] = df[col].astype(str).str.strip()

    # Обработка nullable колонок
    for col in NULLABLE_COLUMNS:
        if col in df.columns:
            df[col] = df[col].replace(['nan', 'None', 'NaN', 'null'], np.nan)
            if col in ['zakaz_klienta_uuid', 'nomenklatura_uuid']:
                df[col] = df[col].where(pd.notnull(df[col]), None)
            else:
                df[col] = df[col].fillna('')

    # Убеждаемся, что колонка biznes_yunit_nm существует
    if 'biznes_yunit_nm' not in df.columns:
        df['biznes_yunit_nm'] = None
    else:
        df['biznes_yunit_nm'] = df['biznes_yunit_nm'].fillna('')

    # Извлекаем месяц и год для кластеризации
    if 'period_dt' in df.columns:
        if not pd.api.types.is_datetime64_any_dtype(df['period_dt']):
            df['period_dt'] = pd.to_datetime(df['period_dt'], errors='coerce')

        df['month'] = df['period_dt'].dt.month
        df['year'] = df['period_dt'].dt.year



    # Функция для присвоения кластера
    # Партнёры, для которых GOURMIX/Сиропы уходят в LAV-company (янв–март)
    # ---------- Справочники ----------

    def _norm(val):
        """NaN/None/'nan'/'None'/'null' -> ''; иначе строка без пробелов по краям."""
        if pd.isnull(val):
            return ''
        s = str(val).strip()
        if s.lower() in ('nan', 'none', 'null'):
            return ''
        return s
    # ---------- Справочники ----------

    # LAV-партнёры (только для января–марта 2026)
    LAV_PARTNERS_JAN_MAR = {
        'МАРР РУССИЯ ООО',
        'ЮЛА ООО',
        'Элит Трейд',
        'Свит Лайф Фудсервис',
        'ОКЕЙ',
        'СПТ-Кама',
        'ИНТЕГРИТА',
        'ГАГАВА РЕСТОРАНТС ООО',
    }

    def _norm(val):
        """NaN/None/'nan'/'None'/'null' -> ''; иначе строка без пробелов по краям."""
        if pd.isnull(val):
            return ''
        s = str(val).strip()
        if s.lower() in ('nan', 'none', 'null'):
            return ''
        return s

    def assign_cluster(row):
        # ============================================================
        # 0. Извлекаем и нормализуем поля
        # ============================================================
        try:
            year_val = int(row['year']) if pd.notnull(row['year']) else 2026
        except Exception:
            year_val = 2026

        try:
            month_val = int(row['month']) if pd.notnull(row['month']) else 1
        except Exception:
            month_val = 1

        organizatsiya = _norm(row.get('organizatsiya_nm', ''))
        napravlenie = _norm(row.get('napravlenie_nm', ''))
        kanal = _norm(row.get('kanal_sbyta_nm', ''))
        marka = _norm(row.get('marka_nm', ''))
        ggrtmc = _norm(row.get('ggrtmc_desc', ''))
        partner = _norm(row.get('partner_nm', ''))
        soglashenie = _norm(row.get('soglashenie_nm', ''))
        kontragent = _norm(row.get('kontragent_nm', ''))
        zavod_nm=_norm(row.get('zavod_nm',''))
        org_low = organizatsiya.lower()
        nap_low = napravlenie.lower()
        kan_low = kanal.lower()
        mark_low = marka.lower()
        ggr_low = ggrtmc.lower()
        part_low = partner.lower()
        sog_low = soglashenie.lower()
        kont_low = kontragent.lower()


        # ============================================================
        # 0.1. ПРАВИЛА ТОЛЬКО ДЛЯ 2026 ГОДА
        # ============================================================
        if year_val != 2026:
            return None

        # ============================================================
        # 1. ИСКЛЮЧЕНИЯ (внутренние продажи — убрать)
        #    Одинаковы для всех периодов 2026 года.
        # ============================================================

        # organizatciya ВИТЕЛЛА (упр) → partner_nm = Виртекс (упр)
        if org_low == 'вителла (упр)' and part_low == 'виртекс (упр)':
            return 'ПРОЧИЕ ДОХОДЫ'

        # organizatciya Виртекс (упр) → partner_nm = Эко-Спайс + soglashenie_nm = СИМ
        if org_low == 'виртекс (упр)' and part_low == 'эко-спайс' and sog_low == 'сим':
            return 'ПРОЧИЕ ДОХОДЫ'


        '''  WOW-company:
marka_nm = Гурмикс
И
ggrtmc_desc = Паста чили
 '''

        if org_low == 'эко-спайс (упр)' and part_low not in ([str('Наше предприятие').lower(), 'виртекс']):
            return 'Эко-Спайс'


        if mark_low==str('Гурмикс').lower() and ggr_low=='паста чили':
            return 'WOW-company'

        if org_low == 'эко-спайс (упр)' and part_low ==str('Наше предприятие').lower():
            return 'ПРОЧИЕ ДОХОДЫ'

        if org_low == 'виртекс (упр)' and part_low == 'наше предприятие':
            return 'ПРОЧИЕ ДОХОДЫ'

        if  _norm == str('Нет данных').lower():
            return 'ПРОЧИЕ ДОХОДЫ'

        # organizatciya = ВИТЕЛЛА (упр)
        if org_low == 'вителла (упр)':
            if kan_low == 'candy':
                return 'QSR и СТМ'
            return 'Завод Вителла'

        # ============================================================
        # 3. СПЕЦИФИЧНЫЕ ПРАВИЛА ПО ПЕРИОДАМ
        # ============================================================

        # ------------------------------------------------------------
        # 3.1. ПЕРИОД: 1 января – 31 марта
        # ------------------------------------------------------------
        if month_val in (1, 2, 3):

            # --- LAV-company: GOURMIX + Сиропы GOURMIX + партнёр из списка ---
            if (mark_low == 'gourmix'
                    and ggr_low == 'сиропы gourmix'
                    and partner in LAV_PARTNERS_JAN_MAR):
                return 'LAV-company'

            # --- Коммерция и Маркетинг: Глазури Вителла + kanal = Маркетплейс ---
            if ggr_low.startswith('глазури вителла') and kan_low == 'маркетплейс':
                return 'Коммерция и Маркетинг'

            # --- GOURMIX HoReCa: GOURMIX + (Сиропы GOURMIX | Привлеченный ассортимент HoReCa)
            #     + kanal ≠ QSR ---
            if (mark_low == 'gourmix'
                    and ggr_low in ('сиропы gourmix', 'привлеченный ассортимент horeca')
                    and kan_low != 'qsr'):
                return 'GOURMIX HoReCa'

            # --- GOURMIX HoReCa: kanal = HoReCa + napravlenie = QSR ---
            if kan_low == 'horeca' and nap_low == 'qsr':
                return 'GOURMIX HoReCa'

            # --- LAV-company: napravlenie ∈ B2B/B2B помпы/B2B OEM,
            #     НЕ kanal QSR, НЕ kanal CANDY,
            #     НЕ (Гурмикс + Паста чили) ---
            if nap_low in ('b2b', 'b2b помпа', 'b2b помпы', 'b2b oem'):
                if kan_low in ('qsr', 'candy'):
                    return 'QSR и СТМ'
                if mark_low == 'гурмикс' and ggr_low == 'паста чили':
                    return 'WOW-company'
                return 'LAV-company'

            # --- WOW-company: Гурмикс + Паста чили ---
            if mark_low == 'гурмикс' and ggr_low == 'паста чили':
                return 'WOW-company'

            # --- Коммерция и Маркетинг: napravlenie ∈ B2C / B2C OEM / СТМ B2C ---
            if nap_low in ('b2c', 'b2c oem', 'стм b2c'):
                return 'Коммерция и Маркетинг'

            # --- QSR и СТМ: napravlenie = СТМ ---
            if nap_low == 'стм':
                return 'QSR и СТМ'

            # --- QSR и СТМ: kanal = QSR ---
            if kan_low == 'qsr':
                return 'QSR и СТМ'

            # --- QSR и СТМ: kanal = CANDY ---
            if kan_low == 'candy':
                return 'QSR и СТМ'

            ''' И это правило добавить в конец с 1 января по 31 марта:
•    QSR и СТМ:
kanal_sbyta_nm ≠ HoReCa
И
napravlenie_nm = QSR '''
            if kan_low!='HoReCa' and nap_low=='qsr':
                return 'QSR и СТМ'

        # ------------------------------------------------------------
        # 3.2. ПЕРИОД: 1 апреля – 31 мая
        # ------------------------------------------------------------
        elif month_val in (4, 5):

            # --- GOURMIX HoReCa: GOURMIX + Сиропы GOURMIX + kanal ≠ QSR ---
            if (mark_low == 'gourmix'
                    and ggr_low == 'сиропы gourmix'
                    and kan_low != 'qsr'):
                return 'GOURMIX HoReCa'

            # --- GOURMIX HoReCa: GOURMIX + Привлеченный ассортимент HoReCa + kanal HoReCa ---
            if (mark_low == 'gourmix'
                    and ggr_low == 'привлеченный ассортимент horeca'
                    and kan_low == 'horeca'):
                return 'GOURMIX HoReCa'

            # --- GOURMIX HoReCa: kanal = HoReCa + napravlenie = QSR ---
            if kan_low == 'horeca' and nap_low == 'qsr':
                return 'GOURMIX HoReCa'

            # --- Коммерция и Маркетинг: Глазури Вителла + kanal = Маркетплейс ---
            if ggr_low.startswith('глазури вителла') and kan_low == 'маркетплейс':
                return 'Коммерция и Маркетинг'

            # --- WOW-company: Гурмикс + Паста чили ---
            if mark_low == 'гурмикс' and ggr_low == 'паста чили':
                return 'WOW-company'

            # --- LAV-company: napravlenie ∈ B2B/B2B помпы/B2B OEM,
            #     НЕ kanal QSR, НЕ kanal CANDY ---
            if nap_low in ('b2b', 'b2b помпа', 'b2b помпы', 'b2b oem'):
                if kan_low in ('qsr', 'candy'):
                    return 'QSR и СТМ'
                return 'LAV-company'

            # --- Коммерция и Маркетинг: napravlenie ∈ B2C / B2C OEM / СТМ B2C ---
            if nap_low in ('b2c', 'b2c oem', 'стм b2c'):
                return 'Коммерция и Маркетинг'

            # --- QSR и СТМ: napravlenie = СТМ ---
            if nap_low == 'стм':
                return 'QSR и СТМ'

            # --- QSR и СТМ: kanal ≠ HoReCa + napravlenie = QSR ---
            if kan_low != 'horeca' and nap_low == 'qsr':
                return 'QSR и СТМ'

            # --- QSR и СТМ: kanal = QSR ---
            if kan_low == 'qsr':
                return 'QSR и СТМ'

            # --- QSR и СТМ: kanal = CANDY ---
            if kan_low == 'candy':
                return 'QSR и СТМ'

        # ------------------------------------------------------------
        # 3.3. ПЕРИОД: с 1 июня (месяцы 6–12)
        # ------------------------------------------------------------
        else:

            # --- GOURMIX HoReCa: GOURMIX + Сиропы GOURMIX + kanal ≠ QSR ---
            if (mark_low == 'gourmix'
                    and ggr_low == 'сиропы gourmix'
                    and kan_low != 'qsr'):
                return 'GOURMIX HoReCa'

            # --- GOURMIX HoReCa: GOURMIX + Привлеченный ассортимент HoReCa + kanal HoReCa ---
            if (mark_low == 'gourmix'
                    and ggr_low == 'привлеченный ассортимент horeca'
                    and kan_low == 'horeca'):
                return 'GOURMIX HoReCa'

            # --- GOURMIX HoReCa: kanal = HoReCa + napravlenie = QSR ---
            if kan_low == 'horeca' and nap_low == 'qsr':
                return 'GOURMIX HoReCa'

            # --- WOW-company: Гурмикс + Паста чили ---
            if mark_low == 'гурмикс' and ggr_low == 'паста чили':
                return 'WOW-company'

            # --- QSR и СТМ: napravlenie = СТМ B2C + soglashenie = Основное СТМ ---
            if nap_low == 'стм b2c' and sog_low == 'основное стм':
                return 'QSR и СТМ'

            # --- LAV-company: napravlenie ∈ B2B/B2B помпы/B2B OEM,
            #     НЕ kanal QSR, НЕ kanal CANDY, НЕ kanal СТМ, НЕ kanal HoReCa ---
            if nap_low in ('b2b', 'b2b помпа', 'b2b помпы', 'b2b oem'):
                if kan_low in ('qsr', 'candy', 'стм', 'horeca'):
                    if kan_low == 'horeca':
                        return 'GOURMIX HoReCa'
                    return 'QSR и СТМ'
                return 'LAV-company'

            # --- Коммерция и Маркетинг: napravlenie ∈ B2C / B2C OEM / СТМ B2C ---
            if nap_low in ('b2c', 'b2c oem', 'стм b2c'):
                return 'Коммерция и Маркетинг'

            # --- QSR и СТМ: napravlenie = СТМ ---
            if nap_low == 'стм':
                return 'QSR и СТМ'

            # --- QSR и СТМ: kanal ≠ HoReCa + napravlenie = QSR ---
            if kan_low != 'horeca' and nap_low == 'qsr':
                return 'QSR и СТМ'

            # --- QSR и СТМ: kanal = QSR ---
            if kan_low == 'qsr':
                return 'QSR и СТМ'

            # --- QSR и СТМ: kanal = CANDY ---
            if kan_low == 'candy':
                return 'QSR и СТМ'

        # ============================================================
        # 4. Fallback
        # ============================================================
        return None
    # Применяем функцию кластеризации
    df['cluster'] = df.apply(assign_cluster, axis=1)
    # df=df.loc[df['cluster']!='Исключено']
    df['zavod_nm'] = df['zavod_nm'].fillna('Привлеченный ассортимент')
    df['cluster']=np.where((df['zavod_nm']=='Привлеченный ассортимент')&(pd.isna(df['cluster'])),'Привлеченный ассортимент',df['cluster'])
    #меняем  пустой завод на OEM и без OEM
    logging.info(f"{df.loc[(df['zavod_nm']=='Привлеченный ассортимент')&(df['napravlenie_nm'].str.contains(' OEM')),'cluster'].count()} с OEM")
    logging.info(f"{df.loc[(df['zavod_nm']=='Привлеченный ассортимент')&(~(df['napravlenie_nm'].str.contains(' OEM'))),'cluster'].count()} без OEM")

    df['zavod_nm']=np.where(df['zavod_nm']=='Привлеченный ассортимент',np.where(
        df['napravlenie_nm'].str.contains(' OEM'),'OEM без завода','без приписки OEM'),df['zavod_nm'])
    logging.info(f"{df.loc[(df['zavod_nm']=='OEM без завода'),'cluster'].count()} с OEM после замены")
    logging.info(f"{df.loc[(df['zavod_nm']=='без приписки OEM'),'cluster'].count()} без OEM после замены ")
    # Удаляем временные колонки
    df.drop(['month', 'year'], axis=1, inplace=True, errors='ignore')

    # Добавляем метаданные
    df['load_dt'] = datetime.now()

    # Финальная очистка
    for col in NUMERIC_COLUMNS:
        if col in df.columns:
            df[col] = df[col].fillna(0)


    for col in NOT_NULL_COLUMNS:
        if col in df.columns and col != 'period_dt':
            df[col] = df[col].fillna('Нет данных')
            df[col] = df[col].replace(['', 'nan', 'None', 'NaN', 'null'], 'Нет данных')

    if 'period_dt' in df.columns:
        df['period_dt'] = df['period_dt'].fillna(pd.Timestamp.now().normalize())

    # Убеждаемся, что все колонки присутствуют
    for col in ALL_COLUMNS:
        if col not in df.columns:
            logging.warning(f"Добавляем отсутствующую колонку: {col}")
            if col == 'load_dt':
                df[col] = datetime.now()
            elif col in ['cluster', 'biznes_yunit_nm']:
                df[col] = None
            elif col in ['zakaz_klienta_uuid', 'nomenklatura_uuid']:
                df[col] = None
            else:
                df[col] = 'Нет данных'

    # Преобразуем period_dt в правильный формат
    if 'period_dt' in df.columns:
        df['period_dt'] = pd.to_datetime(df['period_dt']).dt.date

    # Для nullable колонок оставляем None
    for col in NULLABLE_COLUMNS:
        if col in df.columns:
            df[col] = df[col].where(pd.notnull(df[col]), None)

    # Сортируем колонки в правильном порядке
    df = df[ALL_COLUMNS]

    # Подготавливаем данные для вставки
    records = df.to_numpy().tolist()

    # Проверяем длину каждой записи
    expected_length = len(ALL_COLUMNS)
    for i, record in enumerate(records):
        if len(record) != expected_length:
            if len(record) < expected_length:
                records[i] = list(record) + [None] * (expected_length - len(record))
            else:
                records[i] = list(record)[:expected_length]

    # 4. Загружаем данные
    logging.info(f"📤 Загружаем {len(records)} записей...")

    upsert_query = """
        INSERT INTO dwh_dm.cd_health_metrics_py (
            period_dt, dokument_nm, zakaz_klienta_uuid, partner_nm,
            kanal_sbyta_nm, kontragent_nm, soglashenie_nm, artikul_cd,
            nomenklatura_nm, nomenklatura_uuid, vid_nomenklatury_nm,
            marka_nm, napravlenie_nm, biznes_yunit_nm, grtmc_desc,
            ggrtmc_desc, zavod_nm, edinitsa_dlya_otchetov_nm,
            menedzher_sogl, biznes_region_sogl, biznes_region_roditel_sogl,
            sklad,  organizatsiya_nm,
                organizatsiya_uuid,weight, kolichestvo_cnt, vyruchka_amt,
            sebestoimost_materialnaya_amt, sebestoimost_proizv_amt,
            sebestoimost_na_edinitsu_amt, p_sebestoimost_materialnaya_amt,
            summa_nds_amt, cluster, load_dt
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s
        )
        ON CONFLICT (dokument_nm, nomenklatura_nm, period_dt) 
        DO UPDATE SET
            zakaz_klienta_uuid = EXCLUDED.zakaz_klienta_uuid,
            partner_nm = EXCLUDED.partner_nm,
            kanal_sbyta_nm = EXCLUDED.kanal_sbyta_nm,
            kontragent_nm = EXCLUDED.kontragent_nm,
            soglashenie_nm = EXCLUDED.soglashenie_nm,
            artikul_cd = EXCLUDED.artikul_cd,
            nomenklatura_uuid = EXCLUDED.nomenklatura_uuid,
            vid_nomenklatury_nm = EXCLUDED.vid_nomenklatury_nm,
            marka_nm = EXCLUDED.marka_nm,
            napravlenie_nm = EXCLUDED.napravlenie_nm,
            biznes_yunit_nm = EXCLUDED.biznes_yunit_nm,
            grtmc_desc = EXCLUDED.grtmc_desc,
            ggrtmc_desc = EXCLUDED.ggrtmc_desc,
            zavod_nm = EXCLUDED.zavod_nm,
            edinitsa_dlya_otchetov_nm = EXCLUDED.edinitsa_dlya_otchetov_nm,
            menedzher_sogl = EXCLUDED.menedzher_sogl,
            biznes_region_sogl = EXCLUDED.biznes_region_sogl,
            biznes_region_roditel_sogl = EXCLUDED.biznes_region_roditel_sogl,
            sklad = EXCLUDED.sklad,
            organizatsiya_nm = EXCLUDED.organizatsiya_nm,
            organizatsiya_uuid = EXCLUDED.organizatsiya_uuid,
            weight = EXCLUDED.weight,
            kolichestvo_cnt = EXCLUDED.kolichestvo_cnt,
            vyruchka_amt = EXCLUDED.vyruchka_amt,
            sebestoimost_materialnaya_amt = EXCLUDED.sebestoimost_materialnaya_amt,
            sebestoimost_proizv_amt = EXCLUDED.sebestoimost_proizv_amt,
            sebestoimost_na_edinitsu_amt = EXCLUDED.sebestoimost_na_edinitsu_amt,
            p_sebestoimost_materialnaya_amt = EXCLUDED.p_sebestoimost_materialnaya_amt,
            summa_nds_amt = EXCLUDED.summa_nds_amt,
            cluster = EXCLUDED.cluster,
            updated_dt = CURRENT_TIMESTAMP
    """

    try:
        cursor.execute("BEGIN")

        # Вставляем батчами по 1000 записей
        batch_size = 1000
        total_loaded = 0

        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            cursor.executemany(upsert_query, batch)
            total_loaded += len(batch)

        connection.commit()
        logging.info(f"✅ Успешно загружено {total_loaded} записей за {year}-{month:02d}")

        # 5. Валидация
        check_query = f"""
            SELECT 
                COUNT(*) as total_records,
                SUM(vyruchka_amt) as total_revenue
            FROM dwh_dm.cd_health_metrics_py
            WHERE EXTRACT(YEAR FROM period_dt) = {year}
              AND EXTRACT(MONTH FROM period_dt) = {month}
        """
        cursor.execute(check_query)
        result = cursor.fetchone()
        total, revenue = result

        logging.info(f"📊 Итог за {year}-{month:02d}: {total} записей, выручка: {revenue:,.2f}" if revenue else f"📊 Итог за {year}-{month:02d}: {total} записей, выручка: 0")

    except Exception as e:
        connection.rollback()
        logging.error(f"❌ Ошибка при загрузке {year}-{month:02d}: {e}")
        raise
    finally:
        cursor.close()
        connection.close()

    return f"Обработан {year}-{month:02d}: загружено {total_loaded} записей"


def process_all_months(**context):
    """
    Обрабатывает все месяцы 2026 года последовательно
    """
    year = 2026
    results = []

    for month in range(1, 13):
        try:
            logging.info(f"{'='*60}")
            logging.info(f"📅 Обработка {year}-{month:02d}")
            logging.info(f"{'='*60}")

            result = process_month(year, month, **context)
            results.append(result)
            logging.info(f"✅ {result}")

        except Exception as e:
            logging.error(f"❌ Ошибка при обработке {year}-{month:02d}: {e}")
            # Продолжаем со следующим месяцем
            results.append(f"Ошибка в {year}-{month:02d}: {str(e)}")

    # Итоговый отчет
    logging.info(f"{'='*60}")
    logging.info("📊 ИТОГОВЫЙ ОТЧЕТ ПО ЗАГРУЗКЕ 2026 ГОДА")
    logging.info(f"{'='*60}")
    for result in results:
        logging.info(f"  - {result}")

    return f"Загружены все месяцы 2026 года"


# --- Определяем операторы ---

create_table = PostgresOperator(
    task_id='create_table',
    postgres_conn_id='postgres_conn',
    sql=CREATE_TABLE_SQL,
    dag=dag
)

start = DummyOperator(
    task_id='start',
    dag=dag
)

process_all = PythonOperator(
    task_id='process_all_months',
    python_callable=process_all_months,
    provide_context=True,
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

# --- Определяем последовательность выполнения ---
start >> create_table >> process_all >> end