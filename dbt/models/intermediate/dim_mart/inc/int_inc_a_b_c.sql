select 
	a.pk,
	min(inc.valid_from) as valid_from
from (
	select
		pk,
		valid_from 
	from {{ ref('int_inc_b') }}

	union

	select
		pk,
		valid_from
	from {{ ref('int_inc_b_snp_1') }}

	union

	select
		pk,
		valid_from 
	from {{ ref('int_inc_c') }}
) inc
inner join {{ ref('stg_snp_a') }} a
	on 1=1
	and inc.pk = a.pk
group by 1