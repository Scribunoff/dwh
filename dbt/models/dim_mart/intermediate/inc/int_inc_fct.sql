select 
	a.pk,
	min(fct.valid_from) as valid_from
from {{ ref('int_inc_fct_pre') }} fct 
inner join {{ ref('stg_snp_a') }} a 
	on 1=1
	and a.bk_fct = fct.pk
group by 1