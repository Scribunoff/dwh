select distinct
	tl.pk,
	c.valid_from,
	c.valid_to
from {{schema_name}}.tl_b{{postfix}} as tl
inner join {{schema_name}}.v_snp_c c
on 1=1
	and tl.bk_C=c.pk 
	and tl.min_dt < c.valid_to