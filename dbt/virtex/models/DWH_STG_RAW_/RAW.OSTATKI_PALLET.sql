{{
    config(schema = 'stg_raw',
    alias = 'OSTATKI_PALLET',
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
    cast("GruppaFinansovogoUcheta_GUID" as uuid) as GRUPPA_FINANSOVOGO_UCHETA_UUID,
    cast(COALESCE("GruppaTovarov_GUID",'11111111-1111-1111-1111-111111111111') as uuid) as GRUPPA_TOVAROV_UUID,
    cast(COALESCE("Napravlenie",'NO_VALUE') as varchar(4000)) as NAPRAVLENIE_NM,
    cast("ParametrData" as timestamp) as PARAMETR_DATA_DTTM,
    cast("Sklad" as varchar(4000)) as SKLAD_NM,
    cast("VidNomenklatury_GUID" as uuid) as VID_NOMENKLATURY_UUID,
    cast(COALESCE("GruppaTovarov",'NO_VALUE') as varchar(4000)) as GRUPPA_TOVAROV_NM,
    cast("KonechnyyOstatokPallet" as numeric(38,3)) as KONECHNYY_OSTATOK_PALLET_CNT,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'OstatkiPallet') }}
