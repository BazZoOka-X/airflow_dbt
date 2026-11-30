{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'VYRUCHKA_SEBESTOIMOST_PRODAZH'
    )
}}
select * from {{ref('DDS.VYRUCHKA_SEBESTOIMOST_PRODAZH')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'