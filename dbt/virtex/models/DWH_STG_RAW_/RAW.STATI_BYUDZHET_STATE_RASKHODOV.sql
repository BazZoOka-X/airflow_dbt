{{
    config(schema = 'stg_raw',
    alias = 'STATI_BYUDZHET_STATE_RASKHODOV',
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
    cast("StatyaRaskhodovDDS_GUID" as uuid) as STATYA_RASKHODOV_UUID,
    cast("StatyaByudzheta_GUID" as uuid) as STATYA_BYUDZHETA_UUID,
    cast("StatyaRaskhodovDDS" as varchar(4000)) as STATYA_RASKHODOV_NM,
    cast("TipStatiRaskhodovDDS" as varchar(200)) as TIP_STATI_RASKHODOV_NM,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'SootvetstvieStatiByudzhetaStateRaskhodovDDS') }}
