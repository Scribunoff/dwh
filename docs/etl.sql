max_date = '2999-12-31 00:00:00'
version_id = min(version_id) from etl_state where mart_name in ();

--inc:
create table inc_a as 
(
	select 
		pk,
		min(valid_from) as valid_from
	from f_inc_a(left_version, right_version)
	group by 1
);


create table inc_b as 
(
	select 
		pk,
		min(valid_from) as valid_from
	from f_inc_b(left_version, right_version)
	group by 1
);

create table inc_b_snp_1 as 
(
	select 
		inc.pk,
		min(inc.valid_from) as valid_from
	from f_inc_b(left_version, right_version) inc
	left join f_inc_b(0, left_version - 1) snp_1
	on 1=1
		and snp_1.pk = inc.pk 
		and snp_1.bk_c = inc.bk_c
		and snp_1.bk_rest = inc.bk_rest
	where 1=1
		and snp_1.pk is null
	group by 1
);

create table inc_c_pre as 
(
	select 
		pk,
		min(valid_from) as valid_from
	from f_inc_c(left_version, right_version)
	group by 1
);

create table inc_c as 
(
	select 
		b.pk,
		min(c.valid_from) as valid_from
	from inc_c_pre c 
	inner join v_snp_b b
		on 1=1
		and b.bk_c = c.pk
	group by 1
);

create table inc_a_b_c as 
(
	select 
		a.pk,
		min(inc.valid_from) as valid_from
	from (
		select
			pk,
			valid_from 
		from inc_b

		union

		select
			pk,
			valid_from
		from inc_b_snp_1

		union

		select
			pk,
			valid_from 
		from inc_c
	) inc
	inner join v_snp_a a
		on 1=1
		and inc.pk = a.pk
	group by 1
);




create table inc_d_pre as 
(
	select 
		pk,
		min(valid_from) as valid_from
	from f_inc_d(left_version, right_version)
	group by 1
);

create table inc_d as 
(
	select 
		a.pk,
		min(d.valid_from) as valid_from
	from inc_d_pre d 
	inner join v_snp_a a 
		on 1=1
		and a.bk_d = d.pk
	group by 1
);

create table inc_fct_pre as 
(
	select 
		pk,
		min(processed_dttm) as valid_from
	from f_inc_a_fct(left_version, right_version)
	group by 1
);

create table inc_fct as 
(
	select 
		a.pk,
		min(fct.valid_from) as valid_from
	from inc_fct_pre fct 
	inner join v_snp_a a 
		on 1=1
		and a.bk_fct = fct.pk
	group by 1
);

create table inc_res as 
(
	select 
		inc.pk,
		min(inc.valid_from) as valid_from
	from (
		select
			pk,
			valid_from 
		from inc_a

		union

		select
			pk,
			valid_from 
		from inc_b

		union 

		select
			pk,
			valid_from 
		from inc_a_b_c

		union 

		select
			pk,
			valid_from 
		from inc_d

		union 

		select
			pk,
			valid_from 
		from inc_fct
	) inc
	group by 1
);



-- tl
create tl_a as
select distinct
	inc.pk,
	a.bk_fct,
	a.bk_D,
	a.valid_from,
	a.valid_to,
	inc.valid_from as min_dt
from inc_res
inner join v_snp_a 
on 1=1
	and inc.pk=a.pk 
	and inc.valid_from < a.valid_to;

create tl_b as
select distinct
	tl.pk,
	tl.min_dt,
	b.bk_C,
	b.valid_from,
	b.valid_to
from tl_a as tl
inner join v_snp_b b
on 1=1
	and tl.pk=b.pk 
	and tl.min_dt < b.valid_to;

create tl_c as
select distinct
	tl.pk,
	c.valid_from,
	c.valid_to
from tl_b as tl
inner join v_snp_c c
on 1=1
	and tl.bk_C=c.pk 
	and tl.min_dt < c.valid_to;

create tl_a_fct as
select
    tl.pk,
    tl.bk_fct,
    max(tl.valid_to) as valid_to,
    min(tl.min_dt)  as min_dt
from tl_a tl
group by 1,2;

create tl_fct as
select distinct tl.pk, fct.processed_dttm as valid_from
from tl_a_fct tl
inner join v_snp_a_fct fct
    on fct.pk = tl.bk_fct
    and tl.min_dt  <= fct.processed_dttm  
    and tl.valid_to >  fct.processed_dttm;

create tl_d as
select distinct
	tl.pk,
	d.valid_from,
	d.valid_to
from tl_a as tl
inner join v_snp_d d
on 1=1
	and tl.bk_D=d.pk 
	and tl.min_dt < d.valid_to;

create tl_res as
select 
	tl.pk,
	tl.valid_from,
	lead(tl.valid_from, 1, cast('2999-12-31 00:00:00' as timestamp(0))) over(partition by tl.pk order by tl.valid_from asc) as valid_to
from (
	select distinct pk, valid_from from tl_a 
	union 
	select distinct pk, valid_from from tl_b 
	union
	select distinct pk, valid_from from tl_c 
	union
	select distinct pk, valid_from from tl_d
	union
	select distinct pk, valid_from from tl_fct 
	union
	select distinct pk, valid_to from tl_a where valid_to <> cast(max_date as timestamp(0))
	union
	select distinct pk, valid_to from tl_b where valid_to <> cast(max_date as timestamp(0))
	union
	select distinct pk, valid_to from tl_c where valid_to <> cast(max_date as timestamp(0))
	union
	select distinct pk, valid_to from tl_d where valid_to <> cast(max_date as timestamp(0))
	union
	select distinct pk, valid_to from tl_fct where valid_to <> cast(max_date as timestamp(0))
) as tl;

-- business

create table step_1 as 
   select
        tl.pk,
        tl.valid_from,
        tl.valid_to,
        A.bk_rest as bk_a, 
		A.bk_fct,               
		A.bk_D            
    from tl_res tl
    inner join v_snp_a A
        on  A.pk          = tl.pk
        and A.valid_from <= tl.valid_from
        and A.valid_to   >  tl.valid_from;

create table step_2 as 
   select
        src.pk,
        src.valid_from,
        src.valid_to,
        src.bk_a,
        A_fct.bk_rest as fct_a,
		src.bk_D            
    from step_1 src
    left join v_snp_a_fct A_fct
        on  A_fct.pk          = src.bk_fct
        and A_fct.valid_from <= src.valid_from
        and A_fct.valid_to   >  src.valid_from;

create table step_3 as 
   select
        src.pk,
        src.valid_from,
        src.valid_to,
        src.bk_a,
        src.fct_a,
		D.bk_rest                as bk_d           
    from step_2 src
    left join v_snp_d D
        on  D.pk          = src.bk_D
        and D.valid_from <= src.valid_from
        and D.valid_to   >  src.valid_from;

create table step_4 as 
   select
        src.pk,
        src.valid_from,
        src.valid_to,
        src.bk_a,
        src.fct_a,
		B.bk_rest                as bk_b,
		B.bk_C,
		src.bk_d           
    from step_3 src
    left join v_snp_b B
        on  B.pk          = tl.pk
        and B.valid_from <= tl.valid_from
        and B.valid_to   >  tl.valid_from;

create table step_5 as 
   select
        src.pk,
        src.valid_from,
        src.valid_to,
        src.bk_a,
        src.fct_a,
		src.bk_b,
		C.bk_rest                as bk_c,
		src.bk_d           
    from step_3 src
    left join v_snp_c C
        on  C.pk          = src.bk_C
        and C.valid_from <= src.valid_from
        and C.valid_to   >  src.valid_from;

create table step_final as (
   select
        src.pk,
        src.valid_from,
        src.valid_to,
        src.bk_a,
        src.fct_a,
		src.bk_b,
		src.bk_c,
		src.bk_d,      
		'branch_b'               as branch_cd,
		false as deleted_flg,
		p_version as version_id
	from step_5 

	union all 

   select
        src.pk,
        src.valid_from,
        src.valid_to,
        src.bk_a,
        src.fct_a,
        null                     as bk_b,
        null                     as bk_c,
		src.bk_d,      
		'branch_a'               as branch_cd,
		false as deleted_flg,
		p_version as version_id
	from step_3 	
);

create table step_del as (
	select
		src.pk,
		src.valid_from,
		src.valid_to,
		src.bk_a, 
		src.fct_a, 
		src.bk_b, 
		src.bk_c, 
		src.bk_d,
		src.branch_cd,
		true                as deleted_flg,
		p_version_id        as version_id
		from raw.dim_mart as src
		left join step_final bl
		on 1=1
			and bl.pk = src.pk
			and bl.valid_from = src.valid_from
			and bl.branch_cd  = src.branch_cd
		where bl.valid_from is null
);

create table step_dlt as (
	select
			pk,
			bk_a,
			fct_a,
			bk_b,
			bk_c,
			bk_d,
			branch_cd,
			valid_from ,
			valid_to,
			deleted_flg,
			version_id
	from step_del
	where 1=1

	union all 

	select
			pk,
			bk_a,
			fct_a,
			bk_b,
			bk_c,
			bk_d,
			branch_cd,
			valid_from ,
			valid_to,
			deleted_flg,
			version_id
	from step_final
	where 1=1
);

insert into raw.dim_mart select * from step_dlt;



