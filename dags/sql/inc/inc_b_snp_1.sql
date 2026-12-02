select 
	inc.pk,
	min(inc.valid_from) as valid_from
from {{schema_name}}.f_inc_b({{left_version_id}}, {{right_version_id}} ) inc
left join {{schema_name}}.f_inc_b(0, {{left_version_id}} - 1) snp_1
on 1=1
	and snp_1.pk = inc.pk 
	and snp_1.bk_c = inc.bk_c
	and snp_1.bk_rest = inc.bk_rest
where 1=1
	and snp_1.pk is null
group by 1
