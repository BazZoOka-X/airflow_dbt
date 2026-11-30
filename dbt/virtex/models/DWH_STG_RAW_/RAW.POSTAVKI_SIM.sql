{{
    config(schema = 'stg_raw',
    alias = 'POSTAVKI_SIM',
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
    cast("ParametrData" as timestamp) as PARAMTR_DATA_DTTM,
    cast("DataPrikhoda" as timestamp) as DATA_PRIODA_DTTM,
    cast("DataPodtverzhdeniya" as DATE) as DATA_PODTVERZHDENIYA_DTTM,
    cast("Nomenklatura_GUID" as uuid) as NOMENKLATURA_UUID,
    cast("Partner_GUID" as uuid) as PARTNER_UUID,
    cast("Kontragent_GUID" as uuid) as KONTRAGENT_UUID,
    cast("ZakazPostavshchiku" as text) as ZAKAZ_POSTAVSHCHIKU_NM,
    cast("DataZakaza" as DATE) as DATA_ZAKAZA_DTTM,
    cast("Nomenklatura" as text) as NOMENKLATURA_NM,
    cast("TSena_VZTS" as numeric(38,3)) as TSENA_VZTS_CNT,
    cast("Stoimost" as numeric(38,3)) as STOIMOST_AMT,
    cast("Kolichestvo" as numeric(38,3)) as KOLICHESTVO_CNT,
    cast("ValyutaZakaza" as text) as VALYUTA_ZAKAZA_NM,
    cast("Valyuta_VZTS" as text) as VALYUTA_VZTS_NM,
    cast("DataOtPlanirovaniya" as DATE) as DATA_OT_PLANOROVANIYA_DTTM,
    cast("Menedzher" as text) as MENEDZHER_NM,
    cast("TSenaOpt" as numeric(38,3)) as TSENA_OPT_CNT,
    cast("RazmerOptovoyPartii" as numeric(38,3)) as RAZMER_OPTOVOI_PARTII_CNT,
    cast("Partner" as text) as PARTNER_NM,
    cast("Kontragent" as text) as KONTRAGENT_NM,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'PostavkiSiM') }}


