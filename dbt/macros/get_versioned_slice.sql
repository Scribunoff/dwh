{% macro get_versioned_slice(
    source_name,
    table_name,
    columns,
    unique_cols=['pk', 'valid_from'],
    left_version_id=none,
    right_version_id=none
) %}
    select distinct on ({{ unique_cols | join(', ') }})
        {{ columns | join(', ') }}
    from {{ source(source_name, table_name) }}
    where deleted_flg is false
      {% if left_version_id is not none %}
        and version_id > {{ left_version_id }}
      {% endif %}
      {% if right_version_id is not none %}
        and version_id <= {{ right_version_id }}
      {% endif %}
    order by {{ unique_cols | join(', ') }}, version_id desc
{%- endmacro %}
