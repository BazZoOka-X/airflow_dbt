{{
    config(schema = 'stg_raw',
    alias = 'PROTSENT_RASPRED_BREIN',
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
    cast("Protsent" as numeric(38,3)) as PROTSENT_RATE,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'ProtsentraspredeleniyaBREIN') }}
