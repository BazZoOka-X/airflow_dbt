{{
    config(
        materialized = 'view',
        schema='V_DDS',
        tags=['ref'],
        alias = 'REF_PL_VID_PRODUCTSII_PO_BU'
    )
}}
select * from {{ref('DDS.REF_PL_VID_PRODUCTSII_PO_BU')}}
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'