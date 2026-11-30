{{
    config(schema = 'stg_raw',
    alias = 'NOMENKLATURA',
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
    cast("GUID" as uuid) as NOMENKLATURA_UUID,
    cast("Artikul" as varchar(50)) as ARTIKUL_CD,
    cast("Brutto" as varchar(4000)) as BRUTTO_AMT,
    cast("EdinitsaDlyaOtchetov" as varchar(4000)) as EDINITSA_DLYA_OTCHETOV_NM,
    cast("GGRTMC" as varchar(4000)) as GGRTMC_DESC,
    cast("GRTMC" as varchar(4000)) as GRTMC_DESC,
    cast("KolichestvoKorobok" as numeric(38,3)) as KOLICHESTVO_KOROBOK_CNT,
    cast("Marka" as varchar(4000)) as MARKA_NM,
    cast("Napravlenie" as varchar(4000)) as NAPRAVLENIE_NM,
    cast("Netto" as numeric(38,3)) as NETTO_AMT,
    cast("Naimenovanie" as varchar(100)) as NOMENKLATURA_NM,
    cast("ParametrPodstrokaNaimenovaniya" as varchar(4000)) as PARAMERT_NAIMENOVANIYA_NM,
    cast("Status" as varchar(4000)) as STATUS_NM,
    cast("VidNomenklatury_GUID" as uuid) as VID_NOMENKLATURY_UUID,
    cast("Zavod" as varchar(4000)) as ZAVOD_NM,
    cast("VidNomenklatury" as varchar(4000)) as VID_NOMENKLATURY_NM,
    cast("OsnovnoySkladPostavki" as varchar(4000)) as OSNOVNOY_SKLAD_POSTAVKI_NM,
    cast("OsnovnoySkladPostavki_GUID" as uuid) as OSNOVNOY_SKLAD_POSTAVKI_UUID,
    cast("DneyZakazaPostavki" as varchar(4000)) as DNEY_ZAKAZA_POSTAVKI_NM,
    cast("KratnostPostavki" as varchar(4000)) as KRATNOST_POSTAVKI_NM,
    cast("MinimalnayaPartiya" as varchar(4000)) as MINIMALNAYA_PARTIYA_NM,
    cast("SrokGodnosti" as int) as SROK_GODNOSTI_CNT,
    cast("OsnovnoyPostavshchik" as varchar(4000)) as OSNOVNOY_POSTAVSHCHIK_NM,
    cast("OsnovnoyPostavshchik_GUID" as uuid) as OSNOVNOY_POSTAVSHCHIK_UUID,
    cast("OsnovnoyMenedzherZakupa" as varchar(4000)) as OSNOVNOY_MENEDZHER_ZAKUPA_NM,
    cast("OsnovnoyMenedzherZakupa_GUID" as uuid) as OSNOVNOY_MENEDZHER_ZAKUPA_UUID,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'Nomenklatura') }}