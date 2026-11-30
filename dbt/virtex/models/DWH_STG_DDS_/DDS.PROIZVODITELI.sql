{{
    config(
        materialized='scd2_dm',
        schema='DDS',
        alias='PROIZVODITELI',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'PROIZVODITELI',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['GUID_UUID'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    GUID_UUID,
    ETO_GRUPPA_FLG,
    NAIMENOVANIE_NM,
    RODITEL_UUID,
    snapshot_date
from 
    {{ref('RAW.PROIZVODITELI')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
