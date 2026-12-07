select 
	a.pk,
	min(d.valid_from) as valid_from
from {{ ref('int_inc_d_pre') }} d 
inner join {{ ref('stg_snp_a') }} a 
	on 1=1
	and a.bk_d = d.pk
group by 1