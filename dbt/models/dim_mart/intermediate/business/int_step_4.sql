select
	src.pk,
	src.valid_from,
	src.valid_to,
	src.bk_a,
	src.fct_a,
	B.bk_rest                as bk_b,
	B.bk_C,
	src.bk_d           
from {{ ref('int_step_3') }} src
left join {{ ref('stg_snp_b') }} B
	on  B.pk          = src.pk
	and B.valid_from <= src.valid_from
	and B.valid_to   >  src.valid_from