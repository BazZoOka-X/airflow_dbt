{{
    config(schema = 'stg_raw',
    alias = 'SOTRUDNIKI',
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
    cast(TO_TIMESTAMP("Period", 'DD.MM.YYYY HH24:MI:SS')::timestamp without time zone as timestamp) as PERIOD_DTTM,
    cast("Sotrudnik_GUID" as uuid) as SOTRUDNIK_UUID,
    cast(CASE WHEN "Dekret" = 'Да' THEN 1 ELSE 0  END as bool) as DEKRET_FLG,
    cast("Dolzhnost" as varchar(4000)) as DOLZHNOST_NM,
    cast("FizicheskoeLitso_GUID" as uuid) as FIZICHESKOE_LITSO_UUID,
    cast("MestoRaboty" as varchar(4000)) as MESTO_RABOTY_DESC,
    cast("PodrazdelenieOrganizatsii" as varchar(4000)) as ORG_PODRAZDELENIE_NM,
    cast("PodrazdelenieOrganizatsii_GUID" as uuid) as ORG_PODRAZDELENIE_UUID,
    cast("Podrazdelenie_GUID" as uuid) as PODRAZDELENIE_UUID,
    cast("Sotrudnik" as varchar(4000)) as SOTRUDNIK_NM,
    cast(CASE WHEN "SVO"= 'Да' THEN 1 ELSE 0  END as bool) as SVO_FLG,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'Sotrudniki') }}
