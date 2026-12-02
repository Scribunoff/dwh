select distinct tl.pk, fct.processed_dttm as valid_from
from {{schema_name}}.tl_a_fct{{postfix}} tl
inner join {{schema_name}}.v_snp_a_fact fct
    on fct.pk = tl.bk_fct
    and tl.min_dt  <= fct.processed_dttm  
    and tl.valid_to >  fct.processed_dttm