{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'OTRAZHENIE_ZARPLATY'
    )
}}
select * from {{ref('DDS.OTRAZHENIE_ZARPLATY')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'