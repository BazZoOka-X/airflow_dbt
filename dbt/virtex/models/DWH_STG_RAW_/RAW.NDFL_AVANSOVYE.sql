{{
    config(schema = 'stg_raw',
    alias = 'NDFL_AVANSOVYE',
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
    cast("AvansovyyOtchet" as varchar(4000)) as AVANSOVYY_OTCHET_NM,
    cast("FizicheskoeLitso_GUID" as uuid) as FIZICHESKOE_LITSO_UUID,
    cast("StatyaRaskhodov_GUID" as uuid) as STATYA_RASKHODOV_UUID,
    cast(COALESCE("NaimenovanieVkhodyashchegoDokumenta",'NO_VALUE') as varchar(128)) as VKHOD_DOKUMENT_NM,
    cast("ParametrData" as timestamp) as PARAMETR_DATA_DTTM,
    cast("Summa" as numeric(38,3)) as SUMMA_AMT,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'NDFLAvansovye') }}
