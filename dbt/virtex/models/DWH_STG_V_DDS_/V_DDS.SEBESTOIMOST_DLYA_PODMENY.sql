{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'SEBESTOIMOST_DLYA_PODMENY'
    )
}}
select * from {{ref('DDS.SEBESTOIMOST_DLYA_PODMENY')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'