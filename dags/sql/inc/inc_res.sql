select 
	inc.pk,
	min(inc.valid_from) as valid_from
from (
	select
		pk,
		valid_from 
	from {{schema_name}}.inc_a{{postfix}}

	union

	select
		pk,
		valid_from 
	from {{schema_name}}.inc_b{{postfix}}

	union 

	select
		pk,
		valid_from 
	from {{schema_name}}.inc_a_b_c{{postfix}}

	union 

	select
		pk,
		valid_from 
	from {{schema_name}}.inc_d{{postfix}}

	union 

	select
		pk,
		valid_from 
	from {{schema_name}}.inc_fct{{postfix}}
) inc
group by 1