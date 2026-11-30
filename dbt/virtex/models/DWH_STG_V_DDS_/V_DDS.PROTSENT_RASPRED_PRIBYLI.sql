{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'PROTSENT_RASPRED_PRIBYLI'
    )
}}
select * from {{ref('DDS.PROTSENT_RASPRED_PRIBYLI')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'