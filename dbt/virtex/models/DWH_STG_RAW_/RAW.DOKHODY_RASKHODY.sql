{{
    config(schema = 'stg_raw',
    alias = 'DOKHODY_RASKHODY',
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
    cast("Analitika1" as varchar(4000)) as ANALITIKA1_DESC,
    cast("Analitika2" as varchar(4000)) as ANALITIKA2_DESC,
    cast("Analitika3" as varchar(4000)) as ANALITIKA3_DESC,
    cast("Analitika4" as varchar(4000)) as ANALITIKA4_DESC,
    cast("Analitika5" as varchar(4000)) as ANALITIKA5_DESC,
    cast("Analitika6" as varchar(4000)) as ANALITIKA6_DESC,
    cast("Dokument" as varchar(4000)) as DOKUMENT_NM,
    cast("Organizatsiya_GUID" as uuid) as ORGANIZATSIYA_UUID,
    cast("Period" as timestamp) as PERIOD_DTTM,
    cast("Podrazdelenie_GUID" as uuid) as PODRAZDELENIE_UUID,
    cast("StatyaByudzhetov_GUID" as uuid) as STATYA_BYUDZHETA_UUID,
    cast("Summa" as numeric(38,3)) as SUMMA_AMT,
    cast("Valyuta" as varchar(4000)) as VALYUTA_CD,
    cast("VidAnalitiki1" as varchar(4000)) as VID_ANALITIKI1_NM,
    cast("VidAnalitiki2" as varchar(4000)) as VID_ANALITIKI2_NM,
    cast("VidAnalitiki3" as varchar(4000)) as VID_ANALITIKI3_NM,
    cast("VidAnalitiki4" as varchar(4000)) as VID_ANALITIKI4_NM,
    cast("VidAnalitiki5" as varchar(4000)) as VID_ANALITIKI5_NM,
    cast("VidAnalitiki6" as varchar(4000)) as VID_ANALITIKI6_NM,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'DokhodyRaskhody') }}
