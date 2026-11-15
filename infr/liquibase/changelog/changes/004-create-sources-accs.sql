CREATE SCHEMA IF NOT EXISTS raw;

--changeset admin:src-a
create view raw.v_snp_a as (
	select
		a.pk,
		a.bk_fct,
		a.bk_d,
		a.bk_rest,
		a.valid_from,
		a.valid_to
	from raw.a as a
	inner join (
		select 
			b.pk, b.valid_from, max(b.version_id) as version_id
		from raw.a as b
		group by b.pk, b.valid_from
	) as b 
	on 1=1
		and a.pk = b.pk
		and a.valid_from = b.valid_from
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false
);

create function raw.f_inc_a(p_from int default 0, p_to int default 9223372036854775807)
returns table (
		pk text,
		bk_fct text,
		bk_d text,
		bk_rest text,
		valid_from timestamp,
		valid_to timestamp
)
language sql stable parallel safe as
$function$
	select
		a.pk,
		a.bk_fct,
		a.bk_d,
		a.bk_rest,
		a.valid_from,
		a.valid_to
	from raw.a as a
	inner join (
		select 
			b.pk, b.valid_from, max(b.version_id) as version_id
		from raw.a as b
		where 1=1
			and b.version_id >= p_from
			and b.version_id <= p_to
		group by b.pk, b.valid_from
	) as b 
	on 1=1
		and a.pk = b.pk
		and a.valid_from = b.valid_from
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false	
$function$;

--changeset admin:src-003
create view raw.v_snp_a_fact as (
	select
		a.pk,
		a.bk_rest,
		a.processed_dttm
	from raw.a_fact as a
	inner join (
		select 
			b.pk, max(b.version_id) as version_id
		from raw.a_fact as b
		group by b.pk
	) as b 
	on 1=1
		and a.pk = b.pk
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false
);

create function raw.f_inc_a_fact(p_from int default 0, p_to int default 9223372036854775807)
returns table (
		pk text,
		bk_rest text,
		processed_dttm timestamp
)
language sql stable parallel safe as
$function$
	select
		a.pk,
		a.bk_rest,
		a.processed_dttm
	from raw.a_fact as a
	inner join (
		select 
			b.pk, max(b.version_id) as version_id
		from raw.a_fact as b
		where 1=1
			and b.version_id >= p_from
			and b.version_id <= p_to
		group by b.pk
	) as b 
	on 1=1
		and a.pk = b.pk
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false	
$function$;

--changeset admin:src-b
create view raw.v_snp_b as (
	select
		a.pk,
		a.bk_c,
		a.bk_rest,
		a.valid_from,
		a.valid_to
	from raw.b as a
	inner join (
		select 
			b.pk, b.valid_from, max(b.version_id) as version_id
		from raw.b as b
		group by b.pk, b.valid_from
	) as b 
	on 1=1
		and a.pk = b.pk
		and a.valid_from = b.valid_from
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false
);

create function raw.f_inc_b(p_from int default 0, p_to int default 9223372036854775807)
returns table (
		pk text,
		bk_c text,
		bk_rest text,
		valid_from timestamp,
		valid_to timestamp
)
language sql stable parallel safe as
$function$
	select
		a.pk,
		a.bk_c,
		a.bk_rest,
		a.valid_from,
		a.valid_to
	from raw.b as a
	inner join (
		select 
			b.pk, b.valid_from, max(b.version_id) as version_id
		from raw.b as b
		where 1=1
			and b.version_id >= p_from
			and b.version_id <= p_to
		group by b.pk, b.valid_from
	) as b 
	on 1=1
		and a.pk = b.pk
		and a.valid_from = b.valid_from
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false	
$function$;

--changeset admin:src-c
create view raw.v_snp_c as (
	select
		a.pk,
		a.bk_rest,
		a.valid_from,
		a.valid_to
	from raw.c as a
	inner join (
		select 
			b.pk, b.valid_from, max(b.version_id) as version_id
		from raw.c as b
		group by b.pk, b.valid_from
	) as b 
	on 1=1
		and a.pk = b.pk
		and a.valid_from = b.valid_from
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false
);

create function raw.f_inc_c(p_from int default 0, p_to int default 9223372036854775807)
returns table (
		pk text,
		bk_rest text,
		valid_from timestamp,
		valid_to timestamp
)
language sql stable parallel safe as
$function$
	select
		a.pk,
		a.bk_rest,
		a.valid_from,
		a.valid_to
	from raw.c as a
	inner join (
		select 
			b.pk, b.valid_from, max(b.version_id) as version_id
		from raw.c as b
		where 1=1
			and b.version_id >= p_from
			and b.version_id <= p_to
		group by b.pk, b.valid_from
	) as b 
	on 1=1
		and a.pk = b.pk
		and a.valid_from = b.valid_from
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false	
$function$;

--changeset admin:src-d
create view raw.v_snp_d as (
	select
		a.pk,
		a.bk_rest,
		a.valid_from,
		a.valid_to
	from raw.d as a
	inner join (
		select 
			b.pk, b.valid_from, max(b.version_id) as version_id
		from raw.d as b
		group by b.pk, b.valid_from
	) as b 
	on 1=1
		and a.pk = b.pk
		and a.valid_from = b.valid_from
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false
);

create function raw.f_inc_d(p_from int default 0, p_to int default 9223372036854775807)
returns table (
		pk text,
		bk_rest text,
		valid_from timestamp,
		valid_to timestamp
)
language sql stable parallel safe as
$function$
	select
		a.pk,
		a.bk_rest,
		a.valid_from,
		a.valid_to
	from raw.d as a
	inner join (
		select 
			b.pk, b.valid_from, max(b.version_id) as version_id
		from raw.d as b
		where 1=1
			and b.version_id >= p_from
			and b.version_id <= p_to
		group by b.pk, b.valid_from
	) as b 
	on 1=1
		and a.pk = b.pk
		and a.valid_from = b.valid_from
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false	
$function$;
