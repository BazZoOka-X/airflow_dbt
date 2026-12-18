
{{
    config(
        schema = 'stg_raw',
        alias = 'REF_SPR_CENTR_BU',
        materialized = 'incremental',
        unique_key = 'snapshot_date',
        incremental_strategy = 'upsert',
        tags=['ref'],
        post_hook = "delete from {{ this }} where snapshot_date < to_date('{{ var('execution_date') }}','YYYY-MM-DD') - interval '5' day",
        meta_schema_name = 'DWH_TEST',
        meta_table_name = 'DWH_MD',
        meta = {
            'load_from_tm': '00:00',
            'load_to_tm': '23:59'
        }
    )
}}

select
    cast(biznes_yunit_nm   as varchar(128)) as BIZNES_YUNIT_NM,
    cast(centr   as varchar(128)) as CENTR_NM,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from {{ source('ref_cs','spr_centr_bu') }}