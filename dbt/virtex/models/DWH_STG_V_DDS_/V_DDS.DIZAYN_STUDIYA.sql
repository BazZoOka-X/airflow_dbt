{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'DIZAYN_STUDIYA'
    )
}}
select * from {{ref('DDS.DIZAYN_STUDIYA')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'