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
