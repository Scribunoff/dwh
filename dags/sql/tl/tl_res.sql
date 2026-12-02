select 
	tl.pk,
	tl.valid_from,
	lead(tl.valid_from, 1, cast('2999-12-31 00:00:00' as timestamp(0))) over(partition by tl.pk order by tl.valid_from asc) as valid_to
from (
	select distinct pk, valid_from from {{schema_name}}.tl_a{{postfix}} 
	union 
	select distinct pk, valid_from from {{schema_name}}.tl_b{{postfix}} 
	union
	select distinct pk, valid_from from {{schema_name}}.tl_c{{postfix}} 
	union
	select distinct pk, valid_from from {{schema_name}}.tl_d{{postfix}}
	union
	select distinct pk, valid_from from {{schema_name}}.tl_fct{{postfix}} 
	union
	select distinct pk, valid_to from {{schema_name}}.tl_a{{postfix}} where valid_to <> cast(max_date as timestamp(0))
	union
	select distinct pk, valid_to from {{schema_name}}.tl_b{{postfix}} where valid_to <> cast(max_date as timestamp(0))
	union
	select distinct pk, valid_to from {{schema_name}}.tl_c{{postfix}} where valid_to <> cast(max_date as timestamp(0))
	union
	select distinct pk, valid_to from {{schema_name}}.tl_d{{postfix}} where valid_to <> cast(max_date as timestamp(0))
	union
	select distinct pk, valid_to from {{schema_name}}.tl_fct{{postfix}} where valid_to <> cast(max_date as timestamp(0))
) as tl