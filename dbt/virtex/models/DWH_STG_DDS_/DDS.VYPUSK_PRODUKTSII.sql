{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='VYPUSK_PRODUKTSII',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'VYPUSK_PRODUKTSII',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['NOMENKLATURA_NM','PODRAZDELENIE_IZGOTOVITEL_NM','NOMENKLATURA_UUID','PODRAZDELENIE_IZGOTOVITEL_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )

        PERIOD_DT,
    cast("Nomenklatura" as text) as NOMENKLATURA_NM,
    cast("PodrazdelenieIzgotovitel" as text) as PODRAZDELENIE_IZGOTOVITEL_NM,
    cast("Vypushcheno" as numeric(38,3)) as VYPUSHCHENO_AMT,
    cast("VypushchenoNetto" as numeric(38,3) ) as VYPUSHCHENO_NETTO_AMT,
    cast("Nomenklatura_GUID" as uuid) as NOMENKLATURA_UUID,
    cast("PodrazdelenieIzgotovitel_GUID" as uuid) as PODRAZDELENIE_IZGOTOVITEL_UUID,


}}
select 
    PERIOD_DT,
    NOMENKLATURA_NM,
    PODRAZDELENIE_IZGOTOVITEL_NM,
    VYPUSHCHENO_AMT,
    VYPUSHCHENO_NETTO_AMT,
    NOMENKLATURA_UUID,
    PODRAZDELENIE_IZGOTOVITEL_UUID,
    snapshot_date
from 
    {{ref('RAW.VYPUSK_PRODUKTSII')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
