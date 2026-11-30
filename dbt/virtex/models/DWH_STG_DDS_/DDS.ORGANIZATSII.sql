{{
    config(
        materialized='scd2_dm',
        schema='DDS',
        alias='ORGANIZATSII',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'ORGANIZATSII',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['ORGANIZATSIYA_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    ORGANIZATSIYA_UUID,
    ORGANIZATSIYA_NM,
    ORG_POLNOE_NM,
    ORG_SOKRASHCHENNOE_NM,
    snapshot_date
from 
    {{ref('RAW.ORGANIZATSII')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
