select distinct
	tl.pk,
	d.valid_from,
	d.valid_to
from {{schema_name}}.tl_a{{postfix}} as tl
inner join {{schema_name}}.v_snp_d d
on 1=1
	and tl.bk_D=d.pk 
	and tl.min_dt < d.valid_to