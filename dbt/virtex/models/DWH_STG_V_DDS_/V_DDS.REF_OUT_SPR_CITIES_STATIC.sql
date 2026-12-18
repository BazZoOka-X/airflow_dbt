{{
    config(
        materialized = 'view',
        schema='V_DDS',
        tags=['ref'],
        alias = 'REF_OUT_SPR_CITIES_STATIC'
    )
}}
select * from {{ref('DDS.REF_OUT_SPR_CITIES_STATIC')}}
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'