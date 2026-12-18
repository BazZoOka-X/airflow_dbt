{{
    config(
        materialized='scd2_dm',
        use_hash_diff=True,
        schema='DDS',
        alias='REF_PL_PRAVILA_RASPRED_BU',
        meta_schema_name='DWH_MD',
        meta_table_name='TASK_LOAD_STAT_DATA',
        temporary_schema = 'TEMP',
        snapshot_source = 'REF_PL_PRAVILA_RASPRED_BU',
        sequence_name='DWH_MD_LOAD_ID_SEQ',
        tags=['ref'],
        primary_key_list=['VID_PRODUCTSII','MARJ_PRIBIL','BIZNES_UNIT','VALID_FROM','VALID_TO'],
        date_load = "'"~var('execution_date')~"'",
        excluded_columns = ['snapshot_date']
        )
}}
select 
    VID_PRODUCTSII,
    MARJ_PRIBIL,
    WOW_COMPANY_PRC,
    ECO_SPISE_PRC,
    BRAND_PRC,
    BIZNES_UNIT,
    COMMENT,
    VALID_FROM,
    VALID_TO,
    snapshot_date
from 
    {{ref('DWH_STG_RAW_REF_PL_PRAVILA_RASPRED_BU')}}
where snapshot_date = to_date('{{ var("execution_date") }}','yyyy-mm-dd')
