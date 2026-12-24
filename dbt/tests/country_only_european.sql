select c.iso_code
from {{ ref('country') }} c
left join {{ ref('european_countries') }} ec
    on c.iso_code = ec.iso_code
where ec.iso_code is null