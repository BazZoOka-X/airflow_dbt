{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'PROTSENT_RASPRED_BREIN'
    )
}}
select * from {{ref('DDS.PROTSENT_RASPRED_BREIN')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'