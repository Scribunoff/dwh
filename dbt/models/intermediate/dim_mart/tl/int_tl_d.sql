select distinct
	tl.pk,
	d.valid_from,
	d.valid_to
from {{ ref('int_tl_a') }} as tl
inner join {{ ref('stg_snp_d') }} d
on 1=1
	and tl.bk_D=d.pk 
	and tl.min_dt < d.valid_to