{#- Average of value weighted by weight, for use in a grouped select. Rows with a
    blank value add nothing to the weight. -#}
{% macro weighted_average(value, weight) -%}
    sum(({{ value }}) * ({{ weight }})) / nullif(sum(case when ({{ value }}) is not null then ({{ weight }}) end), 0)
{%- endmacro %}
