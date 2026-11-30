{{
    config(schema = 'stg_raw',
    alias = 'SPRAVOCHNIK_STATI_BYUDZHETA',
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
    cast("StatyaByudzhetov_GUID" as uuid) as STATYA_BYUDZHETA_UUID,
    cast("Gruppa" as varchar(4000)) as GRUPPA_NM,
    cast("Gruppa_GUID" as uuid) as GRUPPA_UUID,
    cast("Otvetstvennyy10_GUID" as uuid) as OTVETSTVENNYY10_UUID,
    cast("Otvetstvennyy1_GUID" as uuid) as OTVETSTVENNYY1_UUID,
    cast("Otvetstvennyy2_GUID" as uuid) as OTVETSTVENNYY2_UUID,
    cast("Otvetstvennyy3_GUID" as uuid) as OTVETSTVENNYY3_UUID,
    cast("Otvetstvennyy4_GUID" as uuid) as OTVETSTVENNYY4_UUID,
    cast("Otvetstvennyy5_GUID" as uuid) as OTVETSTVENNYY5_UUID,
    cast("Otvetstvennyy6_GUID" as uuid) as OTVETSTVENNYY6_UUID,
    cast("Otvetstvennyy7_GUID" as uuid) as OTVETSTVENNYY7_UUID,
    cast("Otvetstvennyy8_GUID" as uuid) as OTVETSTVENNYY8_UUID,
    cast("Otvetstvennyy9_GUID" as uuid) as OTVETSTVENNYY9_UUID,
    cast("Podgruppa" as varchar(4000)) as PODGRUPPA_NM,
    cast("Podgruppa_GUID" as uuid) as PODGRUPPA_UUID,
    cast("PometkaUdaleniya" as bool) as POMETKA_UDALENIYA_FLG,
    cast("StatyaByudzhetov" as varchar(4000)) as STATYA_BYUDZHETA_NM,
    cast("Podrazdelenie_GUID" as uuid) as PODRAZDELENIE_UUID,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'SpravochnikStatiByudzhetov') }}
