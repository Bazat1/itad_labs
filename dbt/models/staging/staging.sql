-- models/staging/staging.sql
select
    * exclude (duplicate_business_key, negative_carbon_intensity, invalid_share, outside_period),
    duplicate_business_key     as quality_business_key_unique_violated,
    negative_carbon_intensity  as quality_carbon_intensity_non_negative_violated,
    invalid_share              as quality_shares_within_bounds_violated,
    outside_period             as quality_target_period_validity_violated
from {{ ref('checked_country') }}
where not (
    duplicate_business_key
    or negative_carbon_intensity
    or invalid_share
    or outside_period
)