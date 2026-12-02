select distinct
	tl.pk,
	tl.min_dt,
	b.bk_C,
	b.valid_from,
	b.valid_to
from {{schema_name}}.tl_a{{postfix}} as tl
inner join {{schema_name}}.v_snp_b b
on 1=1
	and tl.pk=b.pk 
	and tl.min_dt < b.valid_to