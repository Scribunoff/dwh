--changeset admin:4
CREATE TABLE IF NOT EXISTS raw.dim_mart (
    pk text not null,
    bk_a text,
    fct_a text,
    bk_b text,
    bk_c text,
    bk_d text,
    branch_cd text,
    valid_from timestamp not null,
    valid_to timestamp,
    deleted_flg bool,
    version_id bigint
);