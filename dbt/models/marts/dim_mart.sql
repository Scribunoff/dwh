{{ config(
    materialized='incremental',
    unique_key=['pk', 'valid_from', 'branch_cd'],
    incremental_strategy='delete+insert',
    on_schema_change='fail',
    post_hook="{{ update_etl_state(this.name) }}"
) }}

-- depends_on: {{ ref('int_inc_res') }}

select
    pk::text as pk,
    bk_a::text as bk_a,
    fct_a::text as fct_a,
    bk_b::text as bk_b,
    bk_c::text as bk_c,
    bk_d::text as bk_d,
    branch_cd::text as branch_cd,
    valid_from::timestamp as valid_from,
    valid_to::timestamp as valid_to,
    false::boolean as deleted_flg,
    {{ var('wm') }}::bigint as version_id
from {{ ref('int_step_final') }}

{% if is_incremental() %}
union all

select
    src.pk::text as pk,
    src.bk_a::text as bk_a,
    src.fct_a::text as fct_a,
    src.bk_b::text as bk_b,
    src.bk_c::text as bk_c,
    src.bk_d::text as bk_d,
    src.branch_cd::text as branch_cd,
    src.valid_from::timestamp as valid_from,
    src.valid_to::timestamp as valid_to,
    true::boolean as deleted_flg,
    {{ var('wm') }}::bigint as version_id
from {{ this }} as src
inner join (select distinct pk from {{ ref('int_inc_res') }}) inc
    on src.pk = inc.pk
left join {{ ref('int_step_final') }} bl
    on bl.pk = src.pk
    and bl.valid_from = src.valid_from
    and bl.branch_cd = src.branch_cd
where bl.valid_from is null
  and src.deleted_flg is false
{% endif %}
