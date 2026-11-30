{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'SPRAVOCHNIK_STATI_BYUDZHETA'
    )
}}
select * from {{ref('DDS.SPRAVOCHNIK_STATI_BYUDZHETA')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'