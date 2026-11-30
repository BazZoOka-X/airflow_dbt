{{
    config(
        materialized='scd2_dm',
        schema='DDS',
        alias='SOGLASHENIYA_PO_BYU',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'SOGLASHENIYA_PO_BYU',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['SOGLASHENIE_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    SOGLASHENIE_NM,
    BIZNES_YUNIT_NM,
    snapshot_date
from 
    {{ref('RAW.SOGLASHENIYA_PO_BYU')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
