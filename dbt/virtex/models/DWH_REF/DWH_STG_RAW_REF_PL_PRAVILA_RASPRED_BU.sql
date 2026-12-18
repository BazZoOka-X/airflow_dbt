
{{
    config(
        schema = 'stg_raw',
        alias = 'REF_PL_PRAVILA_RASPRED_BU',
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
    cast(vid_productsii   as varchar(128)) as VID_PRODUCTSII,
    cast(marj_pribil   as varchar(128)) as MARJ_PRIBIL,
    cast(wow_company_prc   as decimal(6,3)) as WOW_COMPANY_PRC,
    cast(eco_spise_prc   as decimal(6,3)) as ECO_SPISE_PRC,
    cast(brand_prc   as decimal(6,3)) as BRAND_PRC,
    cast(biznes_unit   as varchar(128)) as BIZNES_UNIT,
    cast(comment   as varchar(256)) as COMMENT,
    cast(valid_from   as date ) as VALID_FROM,
    cast(valid_to   as date ) as VALID_TO,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from {{ ref('ref_pl_pravila_raspred_bu') }}