{#- FanGraphs returns some text columns (player name, team) as HTML links such
    as <a href="...">Aaron Judge</a>. Return the link text, or the original
    value when it has no markup. -#}
{% macro strip_html(column) -%}
coalesce(nullif(regexp_extract({{ column }}, '>([^<]*)<', 1), ''), {{ column }})
{%- endmacro %}
