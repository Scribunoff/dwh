select 
	pk,
	min(processed_dttm) as valid_from
from {{schema_name}}.f_inc_a_fact( {{left_version_id}}, {{right_version_id}})
group by 1