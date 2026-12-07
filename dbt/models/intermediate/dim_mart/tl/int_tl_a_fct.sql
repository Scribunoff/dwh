select
    tl.pk,
    tl.bk_fct,
    max(tl.valid_to) as valid_to,
    min(tl.min_dt)  as min_dt
from {{ ref('int_tl_a') }} tl
group by 1,2