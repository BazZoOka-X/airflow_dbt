{{
    config(schema = 'stg_raw',
    alias = 'STATI_BYUDZHETOV',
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
 cast("StatyaByudzhetov"as varchar(4000)) as STATYA_BYUDZHETA_NM ,
  cast("StatyaByudzhetov_GUID" as uuid) as STATYA_BYUDZHETA_UUID,
   cast("Gruppa"  as varchar(4000)) as GRUPPA_NM,
   cast("Gruppa_GUID" as uuid) as GRUPPA_UUID,
   cast("Podgruppa"  as varchar(4000)) as PODGRUPPA_NM,
   cast("Podgruppa_GUID" as uuid) as PODGRUPPA_UUID,
   cast("PometkaUdaleniya" as bool) as POMETKA_UDALENIYA_FLG,
   cast( "ParametrNaimenovanieProizvolnayaPodstroka"as varchar(4000)) as PRMTR_NM_PRZVL_PDSTRK,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from
    {{ source('dwh_buh', 'StatiByudzhetov') }}
