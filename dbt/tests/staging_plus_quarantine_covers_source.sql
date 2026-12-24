with src as (
    select count(*) as cnt
    from {{ source('raw', 'owid-energy-data') }}
),
stg as (
    select count(*) as cnt
    from {{ ref('staging') }}
),
qrn as (
    select count(*) as cnt
    from {{ ref('quarantine') }}
)
select
    src.cnt as source_rows,
    stg.cnt as staging_rows,
    qrn.cnt as quarantine_rows
from src
cross join stg
cross join qrn
where src.cnt <> stg.cnt + qrn.cnt