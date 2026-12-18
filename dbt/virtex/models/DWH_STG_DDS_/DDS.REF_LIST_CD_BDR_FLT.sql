{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='REF_LIST_CD_BDR_FLT',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        tags=['ref'],
        snapshot_source = 'REF_LIST_CD_BDR_FLT',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['OBJECT_NM','FLT_CLMN'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    OBJECT_NM,
    FLT_TYPE,
    FLT_CLMN,
    snapshot_date
from 
    {{ref('DWH_STG_RAW_REF_LIST_CD_BDR_FLT')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
