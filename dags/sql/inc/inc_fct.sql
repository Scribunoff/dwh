select 
	a.pk,
	min(fct.valid_from) as valid_from
from {{schema_name}}.inc_fct_pre{{postfix}} fct 
inner join {{schema_name}}.v_snp_a a 
	on 1=1
	and a.bk_fct = fct.pk
group by 1