select
	src.pk,
	src.valid_from,
	src.valid_to,
	src.bk_a,
	src.fct_a,
	B.bk_rest                as bk_b,
	B.bk_C,
	src.bk_d           
from {{schema_name}}.step_3{{postfix}} src
left join {{schema_name}}.v_snp_b B
	on  B.pk          = tl.pk
	and B.valid_from <= tl.valid_from
	and B.valid_to   >  tl.valid_from