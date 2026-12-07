select 
	inc.pk,
	min(inc.valid_from) as valid_from
from {{ ref('stg_inc_b') }} inc
left join ({{ get_versioned_slice(
        'raw', 'b',
        ['pk', 'bk_c', 'bk_rest'],
        right_version_id=var('prev_wm') - 1
    ) }}) as snp_1
on 1=1
	and snp_1.pk = inc.pk 
	and snp_1.bk_c = inc.bk_c
	and snp_1.bk_rest = inc.bk_rest
where 1=1
	and snp_1.pk is null
group by 1
