{{
    config(
        materialized = 'view',
        schema='V_DDS',
        tags=['ref'],
        alias = 'REF_PL_RASPREDELENIE_DRUGIH'
    )
}}
select * from {{ref('DDS.REF_PL_RASPREDELENIE_DRUGIH')}}
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'