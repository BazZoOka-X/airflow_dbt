{{
    config(schema = 'stg_raw',
    alias = 'KLIENTY_IZ_SOGLSHENIY',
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
    cast("Partner" as varchar(4000)) as PARTNER_SOGL,
    cast("Partner_GUID" as uuid) as PARTNER_UUID,
    cast("Menedzher" as varchar(4000)) as MENEDZHER_SOGL,
    cast("Menedzher_GUID" as uuid) as MENEDZHER_UUID,
    cast("BiznesRegion" as varchar(4000)) as BIZNES_REGION_SOGL,
    cast("BiznesRegion_GUID" as uuid) as BIZNES_REGION_UUID,
    cast("BiznesRegionRoditel" as varchar(4000)) as BIZNES_REGION_RODITEL_SOGL,
    cast("BiznesRegionRoditel_GUID" as uuid) as BIZNES_REGION_RODITEL_UUID,
    cast("KanalSbyta" as varchar(4000)) as KANAL_SBYTA_SOGL,
    cast("Soglashenie" as varchar(100)) as SOGLASHENIE_SOGL,
    cast("PometkaUdaleniya" as bool) as POMETKA_UDALENIYA_SOGL,
    cast("ParametrPartnerNaimenovanie" as varchar(4000)) as PARAMETR_PARTNER_NAIMENOVANIE,
    cast("Status" as varchar(4000)) as STATUS_SOGL,
    cast("Soglashenie_GUID" as uuid) as SOGLASHENIE_UUID,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'KlientyIzSoglasheniy') }}
