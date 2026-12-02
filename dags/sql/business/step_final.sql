select
	src.pk,
	src.valid_from,
	src.valid_to,
	src.bk_a,
	src.fct_a,
	src.bk_b,
	src.bk_c,
	src.bk_d,      
	'branch_b'               as branch_cd,
	false as deleted_flg,
	{{right_version_id}}  as version_id
from {{schema_name}}.step_5{{postfix}} src

union all 

select
	src.pk,
	src.valid_from,
	src.valid_to,
	src.bk_a,
	src.fct_a,
	null                     as bk_b,
	null                     as bk_c,
	src.bk_d,      
	'branch_a'               as branch_cd,
	false as deleted_flg,
	{{right_version_id}}  as version_id
from {{schema_name}}.step_3{{postfix}} src