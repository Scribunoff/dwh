select 
	pk,
	min(valid_from) as valid_from
from {{ ref('stg_inc_c') }}
group by 1