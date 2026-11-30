{{
    config(schema = 'stg_raw',
    alias = 'RASKHODY_NA_DOSTAVKU_KLIENTAM',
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
    cast("Analitika_GUID" as uuid) as ANALITIKA_UUID,
    cast("Dokument" as varchar(4000)) as DOKUMENT_NM,
    cast("Analitika" as varchar(4000)) as ANALITIKA_NM,
    cast("Period" as timestamp) as PERIOD_DTTM,
    cast("Soglashenie" as varchar(4000)) as SOGLASHENIE_NM,
    cast("Statya" as varchar(4000)) as STATYA_NM,
    cast("Statya_GUID" as uuid) as STATYA_UUID,
    cast("Summa" as numeric(38,3)) as SUMMA_AMT,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'RaskhodyNaDostavkuKlientam') }}
