select distinct tl.pk, fct.processed_dttm as valid_from
from {{ ref('int_tl_a_fct') }} tl
inner join {{ ref('stg_snp_fct') }} fct
    on fct.pk = tl.bk_fct
    and tl.min_dt  <= fct.processed_dttm  
    and tl.valid_to >  fct.processed_dttm