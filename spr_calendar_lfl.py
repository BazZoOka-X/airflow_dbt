import datetime
import numpy as np
import pandas as pd
from dateutil.relativedelta import relativedelta

import pendulum
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator


# =========================================================
# 1. Функция построения календаря
# =========================================================
def calendar_days(s: datetime, do: datetime, cols_for_return: list = []):
    raznica = (do - s).days + 1
    nachalo = (do - datetime.datetime.now()).days
    print(raznica, nachalo)

    list_of_dates = []
    for i in range(0, raznica):
        date = s + relativedelta(days=i)
        list_of_dates.append(date)

    df = pd.DataFrame(data={'date': list_of_dates})
    df['date'] = pd.to_datetime(df['date'])

    # ---- сегодняшняя дата ----
    today = pd.Timestamp(datetime.datetime.now().date())
    df['segodnya'] = today
    df['data_segodnya'] = df['segodnya'] == df['date']
    df.drop(columns=['segodnya'], inplace=True)
    # ---- базовые атрибуты даты ----
    dict_month_name={1:{'f':'Январь','sec':'Января'},
                     2:{'f':'Февраль','sec':'Февраля'},
                     3:{'f':'Март','sec':'Марта'},
                     4:{'f':'Апрель','sec':'Апреля'},
                     5:{'f':'Май','sec':'Мая'},
                     6:{'f':'Июнь','sec':'Июня'},
                     7:{'f':'Июля','sec':'Июля'},
                     8:{'f':'Август','sec':'Августа'},
                     9:{'f':'Сентябрь','sec':'Сентября'},
                     10:{'f':'Октябрь','sec':'Октября'},
                     11:{'f':'Ноябрь','sec':'Ноября'},
                     12:{'f':'Декабрь','sec':'Декабря'}}
    df['month_number'] = df['date'].dt.month
    df['year_number'] = df['date'].dt.year
    df['week_day'] = df['date'].dt.weekday            # 0=Пн … 6=Вс
    df['date_inverse'] = df['date'].apply(lambda x: x.strftime('%d.%m.%Y'))
    df['date_named_full'] = df['date'].apply(lambda x: x.strftime('%d ')+dict_month_name.get(int(x.month),{}).get('sec','None')+x.strftime(' %Y'))
    df['month_name']= df['date'].apply(lambda x: dict_month_name.get(int(x.month),{}).get('f','None'))
    df['month_name_asc'] = df['date'].apply(lambda x: str('0'+str(int(x.month)) if int(x.month)<10 else str(x.month))+'.'+dict_month_name.get(int(x.month),{}).get('f','None'))
    df['start_of_month'] = df['date'].apply(lambda x: (x - relativedelta(days=x.day)))
    df['end_of_month'] = df['date'].apply(
        lambda x: (x - relativedelta(day=1) + relativedelta(months=+1) - relativedelta(days=1)))

    # ---- существующие флаги ----
    df['last_day_in_month'] = np.where(df['date'] == df['end_of_month'], True, False)
    df['last_day_in_week'] = np.where(
        df['data_segodnya'] == True, True,
        np.where(df['week_day'] == 6, True, False)
    )

    # =========================================================
    # LFL-ПРИЗНАКИ (накопительная логика)
    # =========================================================
    today_doy = today.dayofyear
    today_dom = today.day
    today_weekday = today.weekday()

    df['day_of_year'] = df['date'].dt.dayofyear
    df['lfl_by_year'] = df['day_of_year'] < today_doy
    df['lfl_by_month'] = df['date'].dt.day < today_dom
    df['quarter_number'] = (df['month_number'] - 1) // 3 + 1
    df['quarter_start'] = df['date'].apply(
        lambda x: pd.Timestamp(year=x.year, month=(x.month - 1) // 3 * 3 + 1, day=1)
    )
    df['day_in_quarter'] = (df['date'] - df['quarter_start']).dt.days + 1
    today_quarter_start = pd.Timestamp(
        year=today.year, month=(today.month - 1) // 3 * 3 + 1, day=1
    )
    today_day_in_quarter = (today - today_quarter_start).days + 1
    df['lfl_by_quarter'] = df['day_in_quarter'] < today_day_in_quarter
    df.drop(columns=['quarter_start'], inplace=True)

    df['lfl_by_week'] = df['week_day'] < today_weekday

    # =========================================================
    # ПЕРИОДЫ: месяц → month_comparison
    # =========================================================
    today_year = today.year
    today_month = today.month

    if today_month == 1:
        prev_month_year, prev_month = today_year - 1, 12
    else:
        prev_month_year, prev_month = today_year, today_month - 1

  

    def _month_flag(row):
        if row['year_number'] == today_year and row['month_number'] == today_month:
            return 'tm'
        if row['year_number'] == prev_month_year and row['month_number'] == prev_month:
            return 'pm'
        if row['year_number'] == today_year - 1 and row['month_number'] == today_month:
            return 'tmpg'
        if row['year_number'] == prev_month_year - 1 and row['month_number'] == prev_month:
            return 'pmpg'
        return None

    df['month_comparison'] = df.apply(_month_flag, axis=1)

    # =========================================================
    # ПЕРИОДЫ: неделя (ISO) → week_comparison + iso_year/iso_week
    # =========================================================
    df['iso_year'] = df['date'].dt.isocalendar().year.astype(int)
    df['iso_week'] = df['date'].dt.isocalendar().week.astype(int)
    today_iso_year, today_iso_week, _ = today.isocalendar()

    prev_week_date = today - relativedelta(weeks=1)
    prev_iso_year, prev_iso_week, _ = prev_week_date.isocalendar()

    def _week_flag(row):
        if row['iso_year'] == today_iso_year and row['iso_week'] == today_iso_week:
            return 'tw'
        if row['iso_year'] == prev_iso_year and row['iso_week'] == prev_iso_week:
            return 'pw'
        if row['iso_year'] == today_iso_year - 1 and row['iso_week'] == today_iso_week:
            return 'twpg'
        if row['iso_year'] == prev_iso_year - 1 and row['iso_week'] == prev_iso_week:
            return 'pwpg'
        return None

    df['week_comparison'] = df.apply(_week_flag, axis=1)

    # =========================================================
    # ПЕРИОДЫ: квартал → quarter_comparison
    # =========================================================
    today_quarter = (today_month - 1) // 3 + 1

    if today_quarter == 1:
        prev_quarter_year, prev_quarter = today_year - 1, 4
    else:
        prev_quarter_year, prev_quarter = today_year, today_quarter - 1

    def _quarter_flag(row):
        if row['year_number'] == today_year and row['quarter_number'] == today_quarter:
            return 'tq'
        if row['year_number'] == prev_quarter_year and row['quarter_number'] == prev_quarter:
            return 'pq'
        if row['year_number'] == today_year - 1 and row['quarter_number'] == today_quarter:
            return 'tqpg'
        if row['year_number'] == prev_quarter_year - 1 and row['quarter_number'] == prev_quarter:
            return 'pqpg'
        return None

    df['quarter_comparison'] = df.apply(_quarter_flag, axis=1)


    def _year_flag(row):
        if row['year_number'] == today_year :
            return 'tg'
        if row['year_number'] == today_year-1 :
            return 'pg'
        if row['year_number'] == today_year - 2 :
            return 'pg_1'

    df['year_comparison']=df.apply(_year_flag,axis=1)
    # start_of_year,quarter_nmb_year
    df['start_of_year']=df['date'].apply(lambda x: (x - relativedelta(day=1)-relativedelta(month=1)))
    df['quarter_nmb_year_start']=df['date'].dt.normalize() - pd.offsets.QuarterBegin(startingMonth=1)
    df['quarter_nmb_year']=df['date'].dt.to_period('Q').astype('str')

    # ---- приведение типов и возврат ----
    df['date'] = df['date'].dt.date

    if cols_for_return:
        if 'date' not in cols_for_return:
            cols_for_return.append('date')
        df = df[cols_for_return]

    return df


# =========================================================
# 2. Callable: расчёт + запись
# =========================================================
def build_and_load_calendar_lfl(**context):
    logical_date = context['logical_date']
    start_date = datetime.datetime(logical_date.year - 3, 1, 1)
    end_date = datetime.datetime(logical_date.year, 12, 31)

    all_columns = [
        'date',
        'data_segodnya',
        'month_number',
        'year_number',
        'week_day',
        'date_inverse',
        'date_named_full',
        'month_name',
        'month_name_asc',
        'start_of_month',
        'end_of_month',
        'last_day_in_month',
        'last_day_in_week',
        'day_of_year',
        'lfl_by_year',
        'lfl_by_month',
        'quarter_number',
        'day_in_quarter',
        'lfl_by_quarter',
        'lfl_by_week',
        'month_comparison',
        'iso_year',
        'iso_week',
        'week_comparison',
        'quarter_comparison',
        'year_comparison',
        'start_of_year',
        'quarter_nmb_year_start',
        'quarter_nmb_year'
    ]

    df = calendar_days(start_date, end_date, cols_for_return=all_columns)

    def _py(v):
        if v is None:
            return None
        if isinstance(v, np.bool_):
            return bool(v)
        if isinstance(v, np.integer):
            return int(v)
        if isinstance(v, np.floating):
            return float(v)
        if isinstance(v, pd.Timestamp):
            return v.to_pydatetime()
        return v

    rows = [tuple(_py(row[col]) for col in all_columns) for _, row in df.iterrows()]

    pg_hook = PostgresHook(postgres_conn_id='postgres_conn')
    connection = pg_hook.get_conn()
    cursor = connection.cursor()

    try:
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dwh_serving.caledar_lfl (
                calendar_date      DATE PRIMARY KEY,
                data_segodnya      BOOLEAN,
                month_number       INTEGER,
                year_number        INTEGER,
                week_day           INTEGER,
                date_inverse       TEXT,
                date_named_full    TEXT,
                month_name         TEXT,
                month_name_asc     TEXT,
                start_of_month     DATE,
                end_of_month       DATE,
                last_day_in_month  BOOLEAN,
                last_day_in_week   BOOLEAN,
                day_of_year        INTEGER,
                lfl_by_year        BOOLEAN,
                lfl_by_month       BOOLEAN,
                quarter_number     INTEGER,
                day_in_quarter     INTEGER,
                lfl_by_quarter     BOOLEAN,
                lfl_by_week        BOOLEAN,
                month_comparison   TEXT,
                iso_year           INTEGER,
                iso_week           INTEGER,
                week_comparison    TEXT,
                quarter_comparison TEXT,
                year_comparison TEXT ,
                start_of_year DATE,
                quarter_nmb_year_start DATE,
                quarter_nmb_year TEXT);
        """)

        insert_sql = """
            INSERT INTO dwh_serving.caledar_lfl (
                calendar_date, data_segodnya, month_number, year_number, week_day,
                date_inverse, date_named_full, month_name, month_name_asc,start_of_month, end_of_month,
                last_day_in_month, last_day_in_week, day_of_year, lfl_by_year, lfl_by_month,
                quarter_number, day_in_quarter, lfl_by_quarter, lfl_by_week,
                month_comparison, iso_year, iso_week, week_comparison, quarter_comparison,year_comparison,start_of_year,
                quarter_nmb_year_start,quarter_nmb_year
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (calendar_date) DO UPDATE SET
                data_segodnya      = EXCLUDED.data_segodnya,
                month_number       = EXCLUDED.month_number,
                year_number        = EXCLUDED.year_number,
                week_day           = EXCLUDED.week_day,
                date_inverse       = EXCLUDED.date_inverse,
                date_named_full    = EXCLUDED.date_named_full,
                month_name         = EXCLUDED.month_name,
                month_name_asc     = EXCLUDED.month_name_asc,
                start_of_month     = EXCLUDED.start_of_month,
                end_of_month       = EXCLUDED.end_of_month,
                last_day_in_month  = EXCLUDED.last_day_in_month,
                last_day_in_week   = EXCLUDED.last_day_in_week,
                day_of_year        = EXCLUDED.day_of_year,
                lfl_by_year        = EXCLUDED.lfl_by_year,
                lfl_by_month       = EXCLUDED.lfl_by_month,
                quarter_number     = EXCLUDED.quarter_number,
                day_in_quarter     = EXCLUDED.day_in_quarter,
                lfl_by_quarter     = EXCLUDED.lfl_by_quarter,
                lfl_by_week        = EXCLUDED.lfl_by_week,
                month_comparison   = EXCLUDED.month_comparison,
                iso_year           = EXCLUDED.iso_year,
                iso_week           = EXCLUDED.iso_week,
                week_comparison    = EXCLUDED.week_comparison,
                quarter_comparison = EXCLUDED.quarter_comparison,
                year_comparison    = EXCLUDED.year_comparison,
                start_of_year      = EXCLUDED.start_of_year,
                quarter_nmb_year_start=EXCLUDED.quarter_nmb_year_start,
                quarter_nmb_year   =EXCLUDED.quarter_nmb_year;
        """
        cursor.executemany(insert_sql, rows)
        connection.commit()
        print(f"Записано {len(rows)} строк в caledar_lfl "
              f"за период {start_date.date()} … {end_date.date()}")

    except Exception as e:
        connection.rollback()
        raise e
    finally:
        cursor.close()
        connection.close()


# =========================================================
# 3. DAG
# =========================================================
default_args = {
    'owner': 'airflow',
    'start_date': pendulum.datetime(2026, 1, 1, tz='Asia/Novosibirsk'),
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
}

with DAG(
    dag_id='spr_calendar_lfl',
    default_args=default_args,
    schedule_interval='0 1 * * *',
    catchup=False,
    tags=['lfl', 'calendar', 'daily'],
) as dag:

    build_calendar_task = PythonOperator(
        task_id='build_and_load_calendar_lfl',
        python_callable=build_and_load_calendar_lfl,
        provide_context=True,
    )

    build_calendar_task