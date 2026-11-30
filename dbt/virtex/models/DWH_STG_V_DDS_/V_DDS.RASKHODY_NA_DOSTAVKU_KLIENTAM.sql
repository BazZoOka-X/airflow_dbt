{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'RASKHODY_NA_DOSTAVKU_KLIENTAM'
    )
}}
select * from {{ref('DDS.RASKHODY_NA_DOSTAVKU_KLIENTAM')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'