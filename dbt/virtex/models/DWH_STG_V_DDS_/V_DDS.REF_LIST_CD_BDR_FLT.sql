{{
    config(
        materialized = 'view',
        schema='V_DDS',
        tags=['ref'],
        alias = 'REF_LIST_CD_BDR_FLT'
    )
}}
select * from {{ref('DDS.REF_LIST_CD_BDR_FLT')}}
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'