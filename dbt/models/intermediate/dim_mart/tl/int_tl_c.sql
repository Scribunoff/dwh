select distinct
	tl.pk,
	c.valid_from,
	c.valid_to
from {{ ref('int_tl_b') }} as tl
inner join {{ ref('stg_snp_c') }} c
on 1=1
	and tl.bk_C=c.pk 
	and tl.min_dt < c.valid_to