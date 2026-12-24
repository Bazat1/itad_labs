-- models/marts/source_year_metrics.sql
{{ config(materialized='table') }}

with analysis_base as (
    select *
    from {{ ref('analysis_base') }}
)

select
    dominant_source,
    year,
    count(*)                                         as country_years_count,
    count(distinct country)                          as countries_count,
    count(carbon_intensity_elec)                     as ci_count,
    sum(carbon_intensity_elec)                       as ci_sum,
    avg(carbon_intensity_elec)                       as avg_ci,
    count(renewables_share_elec)                     as ren_count,
    median(renewables_share_elec)                    as median_ren
from analysis_base
group by dominant_source, year
order by dominant_source, year