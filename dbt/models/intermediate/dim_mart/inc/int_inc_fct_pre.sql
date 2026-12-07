select 
	pk,
	min(processed_dttm) as valid_from
from {{ ref('stg_inc_fct') }}
group by 1