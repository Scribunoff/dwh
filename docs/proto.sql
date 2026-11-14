create table raw.A (
	pk text,
	bk_fct text,
	bk_D text,
	bk_rest text,
	valid_from timestamp,
	valid_to timestamp,
	deleted_flg bool,
	version_id bigint
);

create table raw.A_fact (
	pk text,
	bk_rest text,
	processed_dttm timestamp,
	deleted_flg bool,
	version_id bigint
);

create table raw.B (
	pk text,
	bk_C text,
	bk_rest text,
	valid_from timestamp,
	valid_to timestamp,
	deleted_flg bool,
	version_id bigint
);

create table raw.C (
	pk text,
	bk_rest text,
	valid_from timestamp,
	valid_to timestamp,
	deleted_flg bool,
	version_id bigint
);

create table raw.D (
	pk text,
	bk_rest text,
	valid_from timestamp,
	valid_to timestamp,
	deleted_flg bool,
	version_id bigint
);


proto mart:

$p_version_id - определенная версия источников перед расчетом
$p_effective_from - рассчетная дата (на регламенте придумаю, при пересчетах обязательный параметр)

select
	B.pk as pk,
	A.bk_rest as bk_a,
	A_fact.bk_rest as fct_a,
	B.bk_rest as bk_b,
	C.bk_rest as bk_c,
	D.bk_rest as bk_d,
	'branch_b' as branch_cd
	from snp_A
	left join snp_A_fact 
	on 1=1
		and A.bk_fct = A_fct.pk
	left join snp_B
	on 1=1
		and A.pk=B.pk
		and B.valid_from <= p_effective_from
		and B.valid_to > p_effective_from
	left join snp_C
	on 1=1
		and B.bk_C = C.pk
		and C.valid_from <= p_effective_from
		and C.valid_to > p_effective_from
	left join snp_D
	on 1=1
		and A.bk_D = D.pk
		and D.valid_from <= p_effective_from
		and D.valid_to > p_effective_from
	where 1=1
		and A.valid_from <= p_effective_from
		and A.valid_to > p_effective_from
		
union all

select
	A.pk as pk,
	A.bk_rest as bk_a,
	A_fact.bk_rest as fct_a,
	null as bk_b,
	null as bk_c,
	D.bk_rest as bk_d,
	'branch_a' as branch_cd
	from snp_A
	left join snp_A_fact 
	on 1=1
		and A.bk_fct = A_fct.pk
	left join snp_D
	on 1=1
		and A.bk_D = D.pk
		and D.valid_from <= p_effective_from
		and D.valid_to > p_effective_from
	where 1=1
		and A.valid_from <= p_effective_from
		and A.valid_to > p_effective_from


