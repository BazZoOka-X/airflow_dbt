{{
    config(schema = 'stg_raw',
    alias = 'SKLADY',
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
    cast("Period" as Date) as PERIOD_DT,
    cast(COALESCE("Gruppa",'NO_VALUE') as text) as GRUPPA,
    cast(COALESCE("Podgruppa",'NO_VALUE') as text) as PODGRUPPA,
    cast(COALESCE("TSentrMasterstva",'NO_VALUE') as text) as TSENTRMASTERSTVA,
    cast(COALESCE("BiznesYUnit",'NO_VALUE') as text) as BIZNESYUNIT,
    cast("Summa" as numeric(38,3)) as SUMMA_AMT,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'Sklady') }}
