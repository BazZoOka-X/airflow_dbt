{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'POSTAVKI_SIM'
    )
}}
select * from {{ref('DDS.POSTAVKI_SIM')}}
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'