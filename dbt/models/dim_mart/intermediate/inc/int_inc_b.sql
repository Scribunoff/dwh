select 
	pk,
	min(valid_from) as valid_from
from {{ ref('stg_inc_b') }}
group by 1
