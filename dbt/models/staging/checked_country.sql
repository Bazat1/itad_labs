{{ config(materialized='ephemeral') }}

select
    *,
    coalesce(
        count(*) over (partition by country, year) > 1,
        false
    ) as duplicate_business_key,
    coalesce(carbon_intensity_elec < 0, false) as negative_carbon_intensity,
    coalesce(
        renewables_share_elec < 0 or renewables_share_elec > 100
        or coal_share_elec < 0 or coal_share_elec > 100
        or gas_share_elec < 0 or gas_share_elec > 100
        or nuclear_share_elec < 0 or nuclear_share_elec > 100,
        false
    ) as invalid_share,
    coalesce(
        year < {{ var("period_start") }}::int
        or year > {{ var("period_end") }}::int,
        false
    ) as outside_period
from {{ source('raw', 'owid-energy-data') }}