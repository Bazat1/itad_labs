-- models/marts/source_metrics.sql
{{ config(materialized='table') }}

with analysis_base as (
    select *
    from {{ ref('analysis_base') }}
),

grouped as (
    select
        dominant_source,
        count(*)                                     as country_years_count,
        count(distinct country)                      as countries_count,
        count(carbon_intensity_elec)                 as ci_count,
        sum(carbon_intensity_elec)                   as ci_sum,
        avg(carbon_intensity_elec)                   as avg_ci,
        count(renewables_share_elec)                 as ren_count,
        median(renewables_share_elec)                as median_ren
    from analysis_base
    group by dominant_source
)

select
    dominant_source,
    country_years_count,
    countries_count,
    ci_count,
    ci_sum,
    avg_ci,
    ren_count,
    median_ren,
    100.0 * country_years_count
        / nullif(sum(country_years_count) over (), 0) as percent_of_country_years
from grouped
order by country_years_count desc, dominant_source