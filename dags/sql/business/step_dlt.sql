select
		pk,
		bk_a,
		fct_a,
		bk_b,
		bk_c,
		bk_d,
		branch_cd,
		valid_from ,
		valid_to,
		deleted_flg,
		version_id
from raw.step_del{{postfix}}
where 1=1

union all 

select
		pk,
		bk_a,
		fct_a,
		bk_b,
		bk_c,
		bk_d,
		branch_cd,
		valid_from ,
		valid_to,
		deleted_flg,
		version_id
from {{schema_name}}.step_final{{postfix}}
where 1=1