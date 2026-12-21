-- dbt/tests/assert_staging_has_no_negative_ci.sql
-- В staging не должно быть отрицательной углеродоёмкости.
select *
from {{ ref('staging') }}
where carbon_intensity_elec < 0