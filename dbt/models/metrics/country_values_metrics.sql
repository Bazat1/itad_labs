-- models/marts/country_year_values.sql
{{ config(materialized='table') }}

select
    country,
    year,
    dominant_source,
    carbon_intensity_elec,
    renewables_share_elec
from {{ ref('analysis_base') }}
where carbon_intensity_elec is not null
  and renewables_share_elec is not null
order by country, year