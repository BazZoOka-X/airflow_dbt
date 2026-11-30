{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'DOKHODY_RASKHODY'
    )
}}
select * from {{ref('DDS.DOKHODY_RASKHODY')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'