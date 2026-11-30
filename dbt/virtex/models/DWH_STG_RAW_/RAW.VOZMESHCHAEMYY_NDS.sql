{{
    config(schema = 'stg_raw',
    alias = 'VOZMESHCHAEMYY_NDS',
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
    cast("Dokument_GUID" as uuid) as DOKUMENT_UUID,
    cast("DataDokumenta" as timestamp) as DATA_DOKUMENTA_DTTM,
    cast("Dokument" as varchar(4000)) as DOKUMENT_NM,
    cast("Nomenklatura" as varchar(4000)) as NOMENKLATURA_NM,
    cast("Nomenklatura_GUID" as uuid) as NOMENKLATURA_UUID,
    cast("SummaNDS" as numeric(38,3)) as SUMMA_NDS_AMT,
    cast("ZakazKlienta" as varchar(4000)) as ZAKAZ_KLIENTA_NM,
    cast("ZakazKlienta_GUID" as uuid) as ZAKAZ_KLIENTA_UUID,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'VozmeshchaemyyNDS') }}
