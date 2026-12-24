{{ config(materialized='ephemeral') }}

select *
from {{ ref('country') }}
where year between {{ var('period_start') }} and {{ var('period_end') }}