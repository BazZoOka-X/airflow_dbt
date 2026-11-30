{{
    config(schema = 'stg_raw',
    alias = 'FIZICHESKIE_LITSA',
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
    cast("GUID" as uuid) as FIZICHESKOE_LITSO_UUID,
    cast("FIO" as varchar(100)) as FIZICHESKOE_LITSO_NM,
    cast("Initsialy" as varchar(10)) as INITSIALY_NM,
    cast("INN" as varchar(12)) as INN_CD,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'FizicheskieLitsa') }}
