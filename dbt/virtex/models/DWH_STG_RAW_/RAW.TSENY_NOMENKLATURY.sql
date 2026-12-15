{{
    config(schema = 'stg_raw',
    alias = 'TSENY_NOMENKLATURY',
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
    cast("Period" as  timestamp) as PERIOD_DT,
	cast("Nomenklatura" as text) as NOMENKLATURA_NM,
	cast("Nomenklatura_GUID" as uuid) NOMENKLATURA_UUID,
	cast("VidTSeny" as text) as VID_TSENI,
	cast("TSena" as numeric(18, 2)) as TSENA_AMT,
	cast("Valyuta" as text) as VALYUTA,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'TSenyNomenklatury') }}