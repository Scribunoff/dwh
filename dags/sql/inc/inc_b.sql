select 
	pk,
	min(valid_from) as valid_from
from {{schema_name}}.f_inc_b({{left_version}}, {{right_version}})
group by 1
