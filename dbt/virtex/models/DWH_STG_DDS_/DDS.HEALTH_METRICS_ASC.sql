{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='HEALTH_METRICS_ASC',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'HEALTH_METRICS_ASC',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['NMBR_ID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    NM_DESC,
    NMBR_ID,
    snapshot_date
from 
    {{ref('DWH_STG_RAW_REF')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
