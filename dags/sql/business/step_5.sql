select
	src.pk,
	src.valid_from,
	src.valid_to,
	src.bk_a,
	src.fct_a,
	src.bk_b,
	C.bk_rest                as bk_c,
	src.bk_d           
from {{schema_name}}.step_4{{postfix}} src
left join {{schema_name}}.v_snp_c C
	on  C.pk          = src.bk_C
	and C.valid_from <= src.valid_from
	and C.valid_to   >  src.valid_from