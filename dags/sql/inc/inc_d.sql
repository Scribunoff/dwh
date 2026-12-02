select 
	a.pk,
	min(d.valid_from) as valid_from
from {{schema_name}}.inc_d_pre{{postfix}} d 
inner join {{schema_name}}.v_snp_a a 
	on 1=1
	and a.bk_d = d.pk
group by 1