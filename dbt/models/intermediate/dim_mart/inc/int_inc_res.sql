select 
	inc.pk,
	min(inc.valid_from) as valid_from
from (
	select
		pk,
		valid_from 
	from {{ ref('int_inc_a') }}

	union

	select
		pk,
		valid_from 
	from {{ ref('int_inc_b') }}

	union 

	select
		pk,
		valid_from 
	from {{ ref('int_inc_a_b_c') }}

	union 

	select
		pk,
		valid_from 
	from {{ ref('int_inc_d') }}

	union 

	select
		pk,
		valid_from 
	from {{ ref('int_inc_fct') }}
) inc
group by 1