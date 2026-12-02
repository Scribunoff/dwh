select 
	a.pk,
	min(inc.valid_from) as valid_from
from (
	select
		pk,
		valid_from 
	from {{schema_name}}.inc_b{{postfix}}

	union

	select
		pk,
		valid_from
	from {{schema_name}}.inc_b_snp_1{{postfix}}

	union

	select
		pk,
		valid_from 
	from {{schema_name}}.inc_c{{postfix}}
) inc
inner join {{schema_name}}.v_snp_a a
	on 1=1
	and inc.pk = a.pk
group by 1