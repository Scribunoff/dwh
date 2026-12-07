select 
	pk,
	min(valid_from) as valid_from
from {{ ref('stg_inc_d') }}
group by 1