
{{
    config(
        schema = 'stg_raw',
        alias = 'REF_PL_RASPREDELENIE_DRUGIH',
        materialized = 'incremental',
        unique_key = 'snapshot_date',
        incremental_strategy = 'upsert',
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
    cast(princip_raspredeleniya   as varchar(128)) as PRINCIP_RASPREDELENIYA,
    cast(centr   as varchar(128)) as CENTR,
    cast(biznes_unit_nm   as varchar(128)) as BIZNES_UNIT_NM,
    cast(dtm as date ) as DTM,
    cast(biznes_unit_nm   as varchar(128)) as BIZNES_UNIT_NM,
    cast(value as numeric(38,3)) as VALUE,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from {{ source('ref_cs','pl_raspredelenie_drugih') }}