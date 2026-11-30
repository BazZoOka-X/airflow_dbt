{{
    config(schema = 'stg_raw',
    alias = 'DIZAYN_STUDIYA',
    materialized = 'incremental', 
    unique_key = 'snapshot_date', 
    incremental_strategy='upsert',
    post_hook = "delete from {{this}} where snapshot_date < to_date('{{ var('execution_date') }}','YYYY-MM-DD') - interval  '5' day",
    meta_schema_name='DWH_TEST',
    meta_table_name='DWH_MD',
    meta = {
        'load_from_tm': '00:00',
        'load_to_tm': '23:59'
    }
    )
}}
select 
    cast("BiznesYUnit" as text) as BIZNES_YUNIT_NM,
    cast("DataVygruzki" as timestamp) as DATA_VYGRUZKI_DTTM,
    cast(COALESCE("KtoOtrabotal",'NO_VALUE') as text) as KTO_OTRABOTAL_NM,
    cast(COALESCE("KtoZakazal",'NO_VALUE') as text) as KTO_ZAKAZAL_NM,
    cast(COALESCE("VidRaboty",'NO_VALUE') as text) as VID_RABOTY_NM,
    cast("KolichestvoSKU" as numeric(38,3)) as KOLICHESTVO_SKU_AMT,
    cast("NaOplatuPoZayavke" as numeric(38,3)) as NA_OPLATU_PO_ZAYAVKE_AMT,
    cast("Stoimost" as numeric(38,3)) as STOIMOST_AMT,
    cast("Zayavka" as text) as ZAYAVKA_NM,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'DizaynStudiya') }}
    WHERE cast("Zayavka" as text)  IS NOT NULL