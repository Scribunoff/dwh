select 
	b.pk,
	min(c.valid_from) as valid_from
from {{ ref('int_inc_c_pre') }} c 
inner join {{{ ref('stg_snp_b') }} b
	on 1=1
	and b.bk_c = c.pk
group by 1