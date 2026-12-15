{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'VYPUSK_PRODUKTSII'
    )
}}
select * from {{ref('DDS.VYPUSK_PRODUKTSII')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'