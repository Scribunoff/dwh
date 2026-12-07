select distinct
	inc.pk,
	a.bk_fct,
	a.bk_D,
	a.valid_from,
	a.valid_to,
	inc.valid_from as min_dt
from {{ ref('int_inc_res') }} inc
inner join {{ ref('stg_snp_a') }} a
on 1=1
	and inc.pk=a.pk 
	and inc.valid_from < a.valid_to