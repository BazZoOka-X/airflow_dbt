{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='SOTRUDNIKI',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'SOTRUDNIKI',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['PERIOD_DTTM','SOTRUDNIK_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    PERIOD_DTTM,
    SOTRUDNIK_UUID,
    DEKRET_FLG,
    DOLZHNOST_NM,
    FIZICHESKOE_LITSO_UUID,
    MESTO_RABOTY_DESC,
    ORG_PODRAZDELENIE_NM,
    ORG_PODRAZDELENIE_UUID,
    PODRAZDELENIE_UUID,
    SOTRUDNIK_NM,
    SVO_FLG,
    snapshot_date
from 
    {{ref('RAW.SOTRUDNIKI')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
