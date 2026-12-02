select
	src.pk,
	src.valid_from,
	src.valid_to,
	src.bk_a,
	src.fct_a,
	D.bk_rest                as bk_d           
from {{schema_name}}.step_2{{postfix}} src
left join {{schema_name}}.v_snp_d D
	on  D.pk          = src.bk_D
	and D.valid_from <= src.valid_from
	and D.valid_to   >  src.valid_from