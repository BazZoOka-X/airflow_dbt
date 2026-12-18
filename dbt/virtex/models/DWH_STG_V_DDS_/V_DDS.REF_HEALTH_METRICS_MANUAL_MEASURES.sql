{{
    config(
        materialized = 'view',
        schema='V_DDS',
        tags=['ref'],
        alias = 'REF_HEALTH_METRICS_MANUAL_MEASURES'
    )
}}
select * from {{ref('DDS.REF_HEALTH_METRICS_MANUAL_MEASURES')}}
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'