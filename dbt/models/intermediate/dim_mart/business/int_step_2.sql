select
    src.pk,
    src.valid_from,
    src.valid_to,
    src.bk_a,
    A_fct.bk_rest as fct_a,
    src.bk_D            
from {{ ref('int_step_1') }} src
left join {{ ref('stg_snp_a_fct') }} A_fct
    on  A_fct.pk          = src.bk_fct
    and A_fct.processed_dttm <= src.valid_from
