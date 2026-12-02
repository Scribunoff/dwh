select 
	pk,
	min(valid_from) as valid_from
from {{schema_name}}.f_inc_b({{left_version_id}}, {{right_version_id}})
group by 1
