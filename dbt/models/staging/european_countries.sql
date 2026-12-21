{{ config(materialized='external', format='parquet') }}

select
    iso_code,
    country_name
from {{ source('raw', 'european_countries') }}