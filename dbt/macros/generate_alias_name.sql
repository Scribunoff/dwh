{% macro generate_alias_name(custom_alias_name=none, node=none) -%}
    {%- set default_alias = node.name -%}
    {%- set base_name = custom_alias_name | trim if custom_alias_name is not none else default_alias -%}
    {{ base_name }}{{ var('postfix', '') }}
{%- endmacro %}
