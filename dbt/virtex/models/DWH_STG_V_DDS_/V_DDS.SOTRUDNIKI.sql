{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'SOTRUDNIKI'
    )
}}
select * from {{ref('DDS.SOTRUDNIKI')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'