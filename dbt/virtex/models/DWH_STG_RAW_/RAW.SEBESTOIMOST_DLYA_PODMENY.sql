{{
    config(schema = 'stg_raw',
    alias = 'SEBESTOIMOST_DLYA_PODMENY',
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
    cast("KHozyaystvennayaOperatsiya" as varchar(4000)) as KHOZYAYSTVENNAYA_OPERATSIYA_NM,
    cast("Nomenklatura_GUID" as uuid) as NOMENKLATURA_UUID,
    cast("Period" as date) as PERIOD_DT,
    cast("Seriya_GUID" as uuid) as SERIYA_UUID,
    cast("Kolichestvo" as numeric(38,3)) as KOLICHESTVO_CNT,
    cast("SebestoimostMaterialnaya" as numeric(38,3)) as SEBESTOIMOST_MATERIALNAYA_AMT,
    cast("SebestoimostMaterialnaya" / "Kolichestvo" as numeric(38,3)) as SEBESTOIMOST_NA_EDINITSU_AMT,
    cast("Seriya" as varchar(4000)) as SERIYA_NM,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'SebestoimostDlyaPodmeny') }}
