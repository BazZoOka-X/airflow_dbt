{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='REF_PL_VID_PRODUCTSII_PO_BU',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        tags=['ref'],
        snapshot_source = 'REF_PL_VID_PRODUCTSII_PO_BU',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        primary_key_list=['NAPRAVLENIE_PRODUCTSII','KANAL_SBYTA','VID_PRODUCTSII'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    NAPRAVLENIE_PRODUCTSII,
    VID_PRODUCTSII,
    KANAL_SBYTA,
    BIZNES_UNIT,
    snapshot_date
from 
    {{ref('DWH_STG_RAW_REF_PL_VID_PRODUCTSII_PO_BU')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
