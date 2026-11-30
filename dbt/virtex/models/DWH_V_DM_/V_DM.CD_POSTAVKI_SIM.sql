{{
    config(
        materialized = 'view',
        schema='V_DM',
        alias = 'CD_POSTAVKI_SIM'
    )
}}
select * from {{ref('DM.CD_POSTAVKI_SIM')}}
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'