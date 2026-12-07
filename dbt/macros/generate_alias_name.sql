{% macro generate_alias_name(custom_alias_name=none, node=none) -%}
    {%- set default_alias = node.name -%}
    {%- set base_name = custom_alias_name | trim if custom_alias_name is not none else default_alias -%}
    {%- set pfx = var('postfix', '') -%}
    {{ base_name }}{{ pfx if pfx is not none else '' }}
{%- endmacro %}
