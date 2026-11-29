--changeset admin:4
create view raw.v_snp_dim_mart as (
	select
		a.pk,
		a.bk_a,
		a.fct_a,
		a.bk_b,
		a.bk_c,
		a.bk_d,
		a.branch_cd,
		a.valid_from,
		a.valid_to
	from raw.dim_mart as a
	inner join (
		select 
			b.pk, b.branch_cd, b.valid_from, max(b.version_id) as version_id
		from raw.dim_mart as b
		group by b.pk, b.branch_cd, b.valid_from
	) as b 
    on 1=1
		and a.pk = b.pk
		and a.branch_cd = b.branch_cd
		and a.valid_from = b.valid_from
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false
);

create function raw.f_inc_dim_mart(p_from int default 0, p_to int default 9223372036854775807)
returns table (
		pk text,
		bk_a text,
		fct_a text,
		bk_b text,
		bk_c text,
		bk_d text,
		branch_cd text,
		valid_from timestamp,
		valid_to timestamp
)
language sql stable parallel safe as
$function$
	select
		a.pk,
		a.bk_a,
		a.fct_a,
		a.bk_b,
		a.bk_c,
		a.bk_d,
		a.branch_cd,
		a.valid_from,
		a.valid_to
	from raw.dim_mart as a
	inner join (
		select 
			b.pk, b.branch_cd, b.valid_from, max(b.version_id) as version_id
		from raw.dim_mart as b
		where 1=1
			and b.version_id >= p_from
			and b.version_id <= p_to
		group by b.pk, b.branch_cd, b.valid_from
	) as b 
    on 1=1
		and a.pk = b.pk
		and a.branch_cd = b.branch_cd
		and a.valid_from = b.valid_from
		and a.version_id = b.version_id
	where 1=1
		and a.deleted_flg is false	
$function$;