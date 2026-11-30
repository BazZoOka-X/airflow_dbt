{{
    config(
        materialized='scd2_dm',
        schema='DDS',
        alias='STATI_BYUDZHET_STATE_RASKHODOV',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'STATI_BYUDZHET_STATE_RASKHODOV',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['STATYA_RASKHODOV_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    STATYA_RASKHODOV_UUID,
    STATYA_BYUDZHETA_UUID,
    STATYA_RASKHODOV_NM,
    TIP_STATI_RASKHODOV_NM,
    snapshot_date
from 
    {{ref('RAW.STATI_BYUDZHET_STATE_RASKHODOV')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
