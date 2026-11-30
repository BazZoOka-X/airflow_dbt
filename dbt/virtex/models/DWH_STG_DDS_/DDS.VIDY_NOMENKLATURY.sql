{{
    config(
        materialized='scd2_dm',
        schema='DDS',
        alias='VIDY_NOMENKLATURY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'VIDY_NOMENKLATURY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['VID_NOMENKLATURY_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    VID_NOMENKLATURY_UUID,
    ETO_GRUPPA_FLG,
    RODITEL_UUID,
    VID_NOMENKLATURY_NM,
    snapshot_date
from 
    {{ref('RAW.VIDY_NOMENKLATURY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
