select
    src.pk,
    src.valid_from,
    src.valid_to,
    src.bk_a,
    A_fct.bk_rest as fct_a,
    src.bk_D            
from {{schema_name}}.step_1{{postfix}} src
left join {{schema_name}}.v_snp_a_fact A_fct
    on  A_fct.pk          = src.bk_fct
    and A_fct.valid_from <= src.valid_from
    and A_fct.valid_to   >  src.valid_from