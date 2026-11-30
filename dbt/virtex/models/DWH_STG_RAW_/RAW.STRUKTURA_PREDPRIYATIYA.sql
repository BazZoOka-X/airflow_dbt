{{
    config(schema = 'stg_raw',
    alias = 'STRUKTURA_PREDPRIYATIYA',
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
    cast("GUID" as uuid) as PODRAZDELENIE_UUID,
    cast("BiznesYUnit_NaimenovanieDlyaPechati" as varchar(100)) as BIZNES_YUNIT_DLYA_PECHATI_NM,
    cast("BiznesYUnit" as varchar(4000)) as BIZNES_YUNIT_NM,
    cast("BiznesYUnit_GUID" as uuid) as BIZNES_YUNIT_UUID,
    cast("NaimenovanieDlyaPechati" as varchar(100)) as PODRAZDELENIE_DLYA_PECHATI_NM,
    cast("Naimenovanie" as varchar(100)) as PODRAZDELENIE_NM,
    cast("Prinadlezhnost" as varchar(4000)) as PRINADLEZHNOST_NM,
    cast("Prinadlezhnost_GUID" as uuid) as PRINADLEZHNOST_UUID,
    cast("Roditel" as varchar(4000)) as RODITEL_NM,
    cast("Roditel_GUID" as uuid) as RODITEL_UUID,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'StrukturaPredpriyatiya') }}
