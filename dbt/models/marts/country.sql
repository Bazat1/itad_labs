-- models/marts/country.sql
with base as (
    select
        s.*,
        ec.country_name,
        greatest(
            coalesce(s.coal_share_elec, -1),
            coalesce(s.gas_share_elec, -1),
            coalesce(s.oil_share_elec, -1),
            coalesce(s.nuclear_share_elec, -1),
            coalesce(s.renewables_share_elec, -1)
        ) as max_share
    from {{ ref('staging') }} as s
    inner join {{ ref('european_countries') }} as ec
        on s.iso_code = ec.iso_code
)

select
    iso_code,
    country,
    country_name,
    year,
    case
        when coal_share_elec is null and gas_share_elec is null and oil_share_elec is null
             and nuclear_share_elec is null and renewables_share_elec is null then null
        when (case when coalesce(coal_share_elec, -1) = max_share then 1 else 0 end
            + case when coalesce(gas_share_elec, -1) = max_share then 1 else 0 end
            + case when coalesce(oil_share_elec, -1) = max_share then 1 else 0 end
            + case when coalesce(nuclear_share_elec, -1) = max_share then 1 else 0 end
            + case when coalesce(renewables_share_elec, -1) = max_share then 1 else 0 end) > 1
            then 'tie'
        when coalesce(renewables_share_elec, -1) = max_share then 'renewables'
        when coalesce(nuclear_share_elec, -1) = max_share then 'nuclear'
        when coalesce(gas_share_elec, -1) = max_share then 'gas'
        when coalesce(oil_share_elec, -1) = max_share then 'oil'
        else 'coal'
    end as dominant_source,
    carbon_intensity_elec,
    renewables_share_elec,
    (carbon_intensity_elec is null) as carbon_intensity_missing_flag
from base