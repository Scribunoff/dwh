select
    tl.pk,
    tl.valid_from,
    tl.valid_to,
    A.bk_rest as bk_a, 
    A.bk_fct,               
    A.bk_D            
from {{schema_name}}.tl_res{{postfix}} tl
inner join {{schema_name}}.v_snp_a A
    on  A.pk          = tl.pk
    and A.valid_from <= tl.valid_from
    and A.valid_to   >  tl.valid_from