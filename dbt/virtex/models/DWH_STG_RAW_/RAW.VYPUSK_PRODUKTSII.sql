{{
    config(schema = 'stg_raw',
    alias = 'VYPUSK_PRODUKTSII',
    materialized = 'incremental', 
    unique_key = 'snapshot_date', 
    incremental_strategy='upsert',
    post_hook = "delete from {{this}} where snapshot_date < to_date('{{ var('execution_date') }}','YYYY-MM-DD') - interval  '5' day",
    meta_schema_name='DWH_TEST',
    meta_table_name='DWH_MD',
    meta = {
        'load_from_tm': '00:00',
        'load_to_tm': '23:59'
    }
    )
}}
	"Period" timestamp(0) NULL,
	"Nomenklatura" varchar(4000) NULL,
	"PodrazdelenieIzgotovitel" varchar(4000) NULL,
	"Vypushcheno" numeric(38, 3) NULL,
	"VypushchenoNetto" numeric(38, 6) NULL,
	"Nomenklatura_GUID" uuid NULL,
	"PodrazdelenieIzgotovitel_GUID" uuid NULL,
);


select 
    cast("Period" as timestamp) as PERIOD_DT,
    cast("Nomenklatura" as text) as NOMENKLATURA_NM,
    cast("PodrazdelenieIzgotovitel" as text) as PODRAZDELENIE_IZGOTOVITEL_NM,
    cast("Vypushcheno" as numeric(38,3)) as VYPUSHCHENO_AMT,
    cast("VypushchenoNetto" as numeric(38,3) ) as VYPUSHCHENO_NETTO_AMT,
    cast("Nomenklatura_GUID" as uuid) as NOMENKLATURA_UUID,
    cast("PodrazdelenieIzgotovitel_GUID" as uuid) as PODRAZDELENIE_IZGOTOVITEL_UUID,
    to_date('{{ var('execution_date') }}','yyyy-mm-dd') as snapshot_date
from 
    {{ source('dwh_buh', 'VypuskProduktsii') }}