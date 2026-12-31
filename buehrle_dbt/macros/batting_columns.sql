{#- Expansion columns of the batting marts. See column_totals.sql for the format. -#}

{% macro batting_fangraphs_columns() %}
    {% set columns = [] %}

    {{ return(columns) }}
{% endmacro %}

{#- FanGraphs columns that are renamed or computed from the staging model. -#}
{% macro batting_fangraphs_sources() %}
    {% set sources = {} %}

    {{ return(sources) }}
{% endmacro %}

{% macro batting_bref_columns() %}
    {% set columns = [] %}

    {{ return(columns) }}
{% endmacro %}

{% macro batting_bref_sources() %}
    {% set sources = {} %}

    {{ return(sources) }}
{% endmacro %}
