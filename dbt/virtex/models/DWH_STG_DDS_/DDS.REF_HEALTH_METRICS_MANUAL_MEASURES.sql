{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='REF_HEALTH_METRICS_MANUAL_MEASURES',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        tags=['ref'],
        snapshot_source = 'REF_HEALTH_METRICS_MANUAL_MEASURES',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['MEASURE_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    COMMENT,
    MEASURE_NM,
    MEASURE_VALUE,
    MEASURE_TYPE,
    snapshot_date
from 
    {{ref('DWH_STG_RAW_REF_HEALTH_METRICS_MANUAL_MEASURES')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
