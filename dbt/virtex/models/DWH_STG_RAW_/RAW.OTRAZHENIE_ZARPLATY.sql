{{
    config(schema = 'stg_raw',
    alias = 'OTRAZHENIE_ZARPLATY',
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
    cast("Dokument" as varchar(4000)) as DOKUMENT_NM,
    cast(COALESCE("Dolzhnost",'NO_VALUE') as varchar(4000)) as DOLZHNOST_NM,
    cast("FizicheskoeLitso_GUID" as uuid) as FIZICHESKOE_LITSO_UUID,
    cast("Organizatsiya_GUID" as uuid) as ORGANIZATSIYA_UUID,
    cast("Podrazdelenie_GUID" as uuid) as PODRAZDELENIE_UUID,
    cast("SposobOtrazheniyaZarplatyVBukhuchete" as varchar(4000)) as SPOSOB_OTRAZHENIYA_ZP_NM,
    cast("VidOperatsii" as varchar(4000)) as VID_OPERATSII_NM,
    cast("FSSNeschastnyeSluchai" as numeric(38,3)) as FSS_NESCHASTNYESLUCHAI_AMT,
    cast("Period" as date) as PERIOD_DT,
    cast("StatyaRaskhodovNeschastnyeSluchai_GUID" as uuid) as STATYA_RASKHODOV_NS_UUID,
    cast("StatyaRaskhodov_GUID" as uuid) as STATYA_RASKHODOV_UUID,
    cast("StatyaRaskhodovVznosy_GUID" as uuid) as STATYA_RASKHODOV_VZNOSY_UUID,
    cast("Summa" as numeric(38,3)) as SUMMA_AMT,
    cast("VznosyPoEdinomuTarifu" as numeric(38,3)) as VZNOSY_PO_EDINOMU_TARIFU_AMT,
    cast("VznosyVsego" as numeric(38,3)) as VZNOSY_VSEGO_AMT,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'OtrazhenieZarplaty') }}
