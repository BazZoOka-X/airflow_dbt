{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='REF_OUT_SPR_SALARY',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        tags=['ref'],
        snapshot_source = 'REF_OUT_SPR_SALARY',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['SUBJECT_NM','OKRUG_NM'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    SUBJECT_NM,
    OKRUG_NM,
    SALARY_AVG,
    PENSION_AVG,
    snapshot_date
from 
    {{ref('DWH_STG_RAW_REF_OUT_SPR_SALARY')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
