{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='REF_OUT_SPR_CITIES_STATIC',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        tags=['ref'],
        snapshot_source = 'REF_OUT_SPR_CITIES_STATIC',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['CITY_NM','STATE_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}

select 
    CITY_NM,
    STATE_NM,
    CITIZEN_CNT,
    snapshot_date
from 
    {{ref('DWH_STG_RAW_REF_OUT_SPR_CITIES_STATIC')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
