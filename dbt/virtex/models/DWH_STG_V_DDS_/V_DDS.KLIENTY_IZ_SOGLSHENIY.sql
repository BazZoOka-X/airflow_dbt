{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'KLIENTY_IZ_SOGLSHENIY'
    )
}}
select * from {{ref('DDS.KLIENTY_IZ_SOGLSHENIY')}}
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'