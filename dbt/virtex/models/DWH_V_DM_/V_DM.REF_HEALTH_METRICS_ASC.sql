{{
    config(
        materialized = 'view',
        schema='V_DM',
        alias = 'REF_HEALTH_METRICS_ASC'
    )
}}
select * from {{ref('DM.REF_HEALTH_METRICS_ASC')}}
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'