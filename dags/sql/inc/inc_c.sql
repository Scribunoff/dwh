select 
	b.pk,
	min(c.valid_from) as valid_from
from {{schema_name}}.inc_c_pre{{postfix}} c 
inner join {{schema_name}}.v_snp_b b
	on 1=1
	and b.bk_c = c.pk
group by 1