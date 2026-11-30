{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'SOTRUDNIKI_VITELLY'
    )
}}
select * from {{ref('DDS.SOTRUDNIKI_VITELLY')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'