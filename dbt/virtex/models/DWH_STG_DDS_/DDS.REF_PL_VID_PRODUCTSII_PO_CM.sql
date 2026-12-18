{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='REF_PL_VID_PRODUCTSII_PO_CM',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        tags=['ref'],
        snapshot_source = 'REF_PL_VID_PRODUCTSII_PO_CM',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['ZAVOD_NM','CENTR_MASTERSTVA'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    VID_PRODUCTSII,
    ZAVOD_NM,
    CENTR_MASTERSTVA,
    snapshot_date
from 
    {{ref('DWH_STG_RAW_REF_PL_VID_PRODUCTSII_PO_CM')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
