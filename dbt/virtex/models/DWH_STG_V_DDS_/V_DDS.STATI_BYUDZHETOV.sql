{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'STATI_BYUDZHETOV'
    )
}}
select * from {{ref('DDS.STATI_BYUDZHETOV')}}
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'