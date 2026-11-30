{{
    config(
        materialized = 'view',
        schema='V_DM',
        alias = 'CD_VYRUCHKA_SEBES_PRODAZH'
    )
}}
select * from {{ref('DM.CD_VYRUCHKA_SEBES_PRODAZH')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'