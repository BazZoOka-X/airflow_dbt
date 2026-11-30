{{
    config(schema = 'stg_raw',
    alias = 'ZAKAZY_NA_PEREMESHCHENIE',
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
    cast("Nomenklatura" as varchar(4000)) as NOMENKLATURA_NM,
    cast("ZakazNaPeremeshchenie" as varchar(4000)) as ZAKAZ_NA_PEREMESHCHENIE_NM,
    cast("GruppaTovarov" as varchar(4000)) as GRUPPA_TOVAROV_NM,
    cast("Napravlenie" as varchar(4000)) as NAPRAVLENIE_NM,
    cast("Nomenklatura_GUID" as uuid) as NOMENKLATURA_UUID,
    cast("ParametrData" as timestamp) as PARAMETR_DATA_DTTM,
    cast("VesBrutto" as numeric(38,3)) as VES_BRUTTO_AMT,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'ZakazyNaPeremeshchenie') }}
