{{
    config(schema = 'stg_raw',
    alias = 'PARTNERY',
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
    cast("GUID" as uuid) as PARTNER_UUID,
    cast("BiznesRegion" as varchar(4000)) as BIZNES_REGION_NM,
    cast("BiznesRegionRoditel" as varchar(4000)) as BIZNES_REGION_RODITEL_NM,
    cast("BiznesRegionRoditel_GUID" as uuid) as BIZNES_REGION_RODITEL_UUID,
    cast("BiznesRegion_GUID" as uuid) as BIZNES_REGION_UUID,
    cast("KanalSbyta" as varchar(4000)) as KANAL_SBYTA_NM,
    cast("Klient" as bool) as KLIENT_FLG,
    cast("Konkurent" as bool) as KONKURENT_FLG,
    cast("OsnovnoyMenedzher" as varchar(4000)) as OSNOVNOY_MENEDZHER_NM,
    cast("ParametrNaimenovanie" as varchar(4000)) as PARAMETR_NAIMENOVANIE_NM,
    cast("Naimenovanie" as varchar(100)) as PARTNER_NM,
    cast("NaimenovaniePolnoe" as varchar(250)) as PARTNER_POLNOE_NM,
    cast("Perevozchik" as bool) as PEREVOZCHIK_FLG,
    cast("Postavshchik" as bool) as POSTAVSHCHIK_FLG,
    cast("ProchieOtnosheniya" as bool) as PROCHIE_OTNOSHENIYA_FLG,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'Partnery') }}
