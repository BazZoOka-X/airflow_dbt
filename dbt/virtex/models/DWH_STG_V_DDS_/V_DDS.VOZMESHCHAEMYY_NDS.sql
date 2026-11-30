{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'VOZMESHCHAEMYY_NDS'
    )
}}
select * from {{ref('DDS.VOZMESHCHAEMYY_NDS')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'