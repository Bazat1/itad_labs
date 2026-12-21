-- models/staging/quarantine.sql
select
    * exclude (duplicate_business_key, negative_carbon_intensity, invalid_share, outside_period),
    concat(
        case when duplicate_business_key then 'business_key_unique;' else '' end,
        case when negative_carbon_intensity then 'carbon_intensity_non_negative;' else '' end,
        case when invalid_share then 'shares_within_bounds;' else '' end,
        case when outside_period then 'target_period_validity;' else '' end
    ) as quality_rule_ids,
    concat(
        case when duplicate_business_key then 'Дублирующийся бизнес-ключ (country, year); ' else '' end,
        case when negative_carbon_intensity then 'Отрицательная углеродоёмкость; ' else '' end,
        case when invalid_share then 'Доля вне диапазона 0–100; ' else '' end,
        case when outside_period then 'Год вне целевого периода; ' else '' end
    ) as quarantine_reason
from {{ ref('checked_country') }}
where duplicate_business_key
   or negative_carbon_intensity
   or invalid_share
   or outside_period