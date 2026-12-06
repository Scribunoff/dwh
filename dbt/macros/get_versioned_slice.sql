{% macro get_versioned_slice(source_name, table_name, columns, left_version_id=none, right_version_id=none) %}
    select distinct on 
    {% if table_name like '%fact%' %}
        (pk)
    {% endif %}
    {% if table_name like '%fact%' %}
        (pk, valid_from)
    {% endif %}
        {{ columns | join(', ') }}
    from {{ source(source_name, table_name) }}
    where 1=1 
        and deleted_flg is false
        {% if left_version_id is not none %}
            and version_id > {{ left_version_id }}
        {% endif %}
        {% if right_version_id is not none %}
            and version_id <= {{ right_version_id }}
        {% endif %}
    order by pk, valid_from, version_id desc
{%- endmacro %}
