{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='REF_PL_RASPREDELENIE_DRUGIH',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'REF_PL_RASPREDELENIE_DRUGIH',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        tags=['ref'],
        primary_key_list=[ 'PRINCIP_RASPREDELENIYA','CENTR_NM', 'BIZNES_YUNIT_NM',  'DTM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    PRINCIP_RASPREDELENIYA,
    CENTR_NM,
    BIZNES_YUNIT_NM,
    DTM,
    VALUE,
    snapshot_date
from 
    {{ref('DWH_STG_RAW_REF_PL_RASPREDELENIE_DRUGIH')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
