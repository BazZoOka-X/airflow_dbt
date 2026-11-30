{{
    config(
        materialized = 'view',
        schema='V_DM',
        alias = 'CD_RASKHODY_NA_DOSTAVKU'
    )
}}
select * from {{ref('DM.CD_RASKHODY_NA_DOSTAVKU')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'