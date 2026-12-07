select distinct
	tl.pk,
	tl.min_dt,
	b.bk_C,
	b.valid_from,
	b.valid_to
from {{ ref('int_tl_a') }} as tl
inner join {{ ref('stg_snp_b') }} b
on 1=1
	and tl.pk=b.pk 
	and tl.min_dt < b.valid_to