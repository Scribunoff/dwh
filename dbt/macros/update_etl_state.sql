{% macro update_etl_state(mart_name) %}
    {% if execute and var('wm', 0) > 0 %}
        INSERT INTO {{ source('raw', 'etl_state') }} (mart_name, version_id, updated_at)
        VALUES ('{{ mart_name }}', {{ var('wm') }}, CURRENT_TIMESTAMP)
        ON CONFLICT (mart_name)
        DO UPDATE SET
            version_id = EXCLUDED.version_id,
            updated_at = CURRENT_TIMESTAMP;
    {% endif %}
{% endmacro %}
