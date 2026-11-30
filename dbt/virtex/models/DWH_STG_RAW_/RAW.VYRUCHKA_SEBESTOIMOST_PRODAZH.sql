{{
    config(schema = 'stg_raw',
    alias = 'VYRUCHKA_SEBESTOIMOST_PRODAZH',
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
    cast("Nomenklatura_GUID" as uuid) as NOMENKLATURA_UUID,
    cast("Seriya_GUID" as uuid) as SERIYA_UUID,
    cast(COALESCE("ZakazKlienta_GUID",'11111111-1111-1111-1111-111111111111') as uuid) as ZAKAZ_KLIENTA_UUID,
    cast("Dokument" as varchar(4000)) as DOKUMENT_NM,
    cast("KHozyaystvennayaOperatsiya" as varchar(4000)) as KHOZYAYSTVENNAYA_OPERATSIYA_NM,
    cast("Kolichestvo" as numeric(38,3)) as KOLICHESTVO_CNT,
    cast("Kontragent" as varchar(4000)) as KONTRAGENT_NM,
    cast("Kontragent_GUID" as uuid) as KONTRAGENT_UUID,
    cast("Napravlenie" as varchar(9)) as NAPRAVLENIE_NM,
    cast("Partner_GUID" as uuid) as PARTNER_UUID,
    cast("Period" as timestamp) as PERIOD_DTTM,
    cast("SebestoimostMaterialnaya" as numeric(38,3)) as SEBESTOIMOST_MATERIALNAYA_AMT,
    cast("SebestoimostProizvodstvennaya" as numeric(38,3)) as SEBESTOIMOST_PROIZV_AMT,
    cast("Seriya" as varchar(4000)) as SERIYA_NM,
    cast("Soglashenie" as varchar(4000)) as SOGLASHENIE_NM,
    cast("Vyruchka" as numeric(38,3)) as VYRUCHKA_AMT,
    cast("ZakazKlienta" as varchar(4000)) as ZAKAZ_KLIENTA_NM,
    cast("Sklad" as varchar(4000)) as SKLAD,
    cast("Sklad_GUID"   as uuid) as SKLAD_UUID,
    cast("Soglashenie_GUID"   as uuid) as SOGLASHENIE_UUID,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date,
    cast("Organizatsiya" as varchar(4000)) as ORGANIZATSIYA_NM,
    cast("Organizatsiya_GUID"  as uuid) as ORGANIZATSIYA_UUID
from 
    {{ source('dwh_buh', 'VyruchkaSebestoimostProdazh') }}
