{{
    config(schema = 'stg_raw',
    alias = 'GRUPPY_FIN_UCHETA_NOMENKLATURY',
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
    cast("GUID" as uuid) as GRUPPA_FINANSOVOGO_UCHETA_UUID,
    cast("EtoGruppa" as bool) as ETO_GRUPPA_FLG,
    cast("Naimenovanie" as varchar(100)) as GRUPPA_FINANSOVOGO_UCHETA_NM,
    cast("Roditel_GUID" as uuid) as RODITEL_UUID,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'GruppyFinansovogoUchetaNomenklatury') }}
