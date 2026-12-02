select 
	pk,
	min(processed_dttm) as valid_from
from {{schema_name}}.f_inc_a_fact( {{left_version}}, {{right_version}})
group by 1