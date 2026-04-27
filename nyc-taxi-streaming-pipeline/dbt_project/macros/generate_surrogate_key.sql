-- macros/generate_surrogate_key.sql

{% macro dbt_utils_generate_surrogate_key(field_list) %}
    to_hex(md5(concat(
        {% for field in field_list %}
            coalesce(cast({{ field }} as string), 'NULL')
            {% if not loop.last %}, '|', {% endif %}
        {% endfor %}
    )))
{% endmacro %}
