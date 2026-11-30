{{
    config(
        materialized = 'view',
        schema='V_DDS',
        alias = 'GRUPPY_FIN_UCHETA_NOMENKLATURY'
    )
}}
select * from {{ref('DDS.GRUPPY_FIN_UCHETA_NOMENKLATURY')}} 
where ('{{ var('af_run_queued_at') }}'::timestamptz) between EFFECTIVE_FROM_DTTM and EFFECTIVE_TO_DTTM
and DELETED_FLG = '0'