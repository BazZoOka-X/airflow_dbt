{{
    config(schema = 'stg_raw',
    alias = 'ORGANIZATSII',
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
    cast("GUID" as uuid) as ORGANIZATSIYA_UUID,
    cast("Naimenovanie" as varchar(50)) as ORGANIZATSIYA_NM,
    cast("NaimenovaniePolnoe" as varchar(250)) as ORG_POLNOE_NM,
    cast("NaimenovanieSokrashchennoe" as varchar(250)) as ORG_SOKRASHCHENNOE_NM,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'Organizatsii') }}
