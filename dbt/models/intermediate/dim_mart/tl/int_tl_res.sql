select 
	tl.pk,
	tl.valid_from,
	lead(tl.valid_from, 1, cast('2999-12-31 00:00:00' as timestamp(0))) over(partition by tl.pk order by tl.valid_from asc) as valid_to
from (
	select distinct pk, valid_from from {{ ref('int_tl_a') }}
	union 
	select distinct pk, valid_from from {{ ref('int_tl_b') }} 
	union
	select distinct pk, valid_from from {{ ref('int_tl_c') }}
	union
	select distinct pk, valid_from from {{ ref('int_tl_d') }}
	union
	select distinct pk, valid_from from {{ ref('int_tl_fct') }}
	union
	select distinct pk, valid_to as valid_from from {{ ref('int_tl_a') }} where valid_to <> cast('{{ var("max_date") }}' as timestamp(0))
	union
	select distinct pk, valid_to as valid_from from {{ ref('int_tl_b') }} where valid_to <> cast('{{ var("max_date") }}' as timestamp(0))
	union
	select distinct pk, valid_to as valid_from from {{ ref('int_tl_c') }} where valid_to <> cast('{{ var("max_date") }}' as timestamp(0))
	union
	select distinct pk, valid_to as valid_from from {{ ref('int_tl_d') }} where valid_to <> cast('{{ var("max_date") }}' as timestamp(0))
) as tl