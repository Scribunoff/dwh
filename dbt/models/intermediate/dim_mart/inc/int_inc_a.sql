select 
	pk,
	min(valid_from) as valid_from
from {{ ref('stg_inc_a') }}
group by 1
