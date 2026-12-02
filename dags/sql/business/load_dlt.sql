select 
    pk  ,
    bk_a ,
    fct_a ,
    bk_b ,
    bk_c ,
    bk_d ,
    branch_cd ,
    valid_from  ,
    valid_to ,
    deleted_flg ,
    version_id::bigint 
from {{schema_name}}.step_dlt{{postfix}}