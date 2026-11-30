{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'OSTATKI_PALLET'
    )
}}
select * from {{ref('DDS.OSTATKI_PALLET')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'