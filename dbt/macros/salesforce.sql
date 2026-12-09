{# Salesforce export formats. Every raw value is text; these turn it into a type, or
   null when the text is not one, so staging can mark the row instead of failing. #}

{# Datetimes arrive as ISO 8601 in UTC: 2026-03-04T10:15:00.000Z #}
{% macro sf_timestamp(column) -%}
    cast(try(from_iso8601_timestamp(trim({{ column }}))) as timestamp(6))
{%- endmacro %}

{% macro sf_date(column) -%}
    try_cast(nullif(trim({{ column }}), '') as date)
{%- endmacro %}

{% macro sf_money(column) -%}
    try_cast(nullif(trim({{ column }}), '') as decimal(18, 2))
{%- endmacro %}

{# Checkboxes are true or false. #}
{% macro sf_flag(column) -%}
    (lower(trim({{ column }})) = 'true')
{%- endmacro %}

{% macro sf_text(column) -%}
    nullif(trim({{ column }}), '')
{%- endmacro %}
