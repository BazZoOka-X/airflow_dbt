
{{
    config(
        schema = 'stg_raw',
        alias = 'REF_PL_VID_PRODUCTSII_PO_BU',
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
    cast(napravlenie_productsii   as varchar(128)) as NAPRAVLENIE_PRODUCTSII,
    cast(vid_productsii   as varchar(128)) as VID_PRODUCTSII,
    cast(kanal_sbyta   as varchar(128)) as KANAL_SBYTA,
    cast(biznes_unit   as varchar(128)) as BIZNES_UNIT,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from {{ source('ref_cs', 'vid_productsii_po_bu')  }}