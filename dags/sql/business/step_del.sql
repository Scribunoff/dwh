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
    {{ right_version_id }}       as version_id
    from {{schema_name}}.dim_mart as src
    left join {{schema_name}}.step_final{{postfix}} bl
    on 1=1
        and bl.pk = src.pk
        and bl.valid_from = src.valid_from
        and bl.branch_cd  = src.branch_cd
    where bl.valid_from is null