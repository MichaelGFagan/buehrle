{#- Expansion columns of the pitching marts. See column_totals.sql for the format. -#}

{% macro pitching_fangraphs_columns() %}
    {% set columns = [] %}

    {{ return(columns) }}
{% endmacro %}

{#- FanGraphs columns that are renamed or computed from the staging model. -#}
{% macro pitching_fangraphs_sources() %}
    {% set sources = {} %}

    {{ return(sources) }}
{% endmacro %}

{% macro pitching_bref_columns() %}
    {% set columns = [] %}

    {{ return(columns) }}
{% endmacro %}

{% macro pitching_bref_sources() %}
    {% set sources = {} %}

    {{ return(sources) }}
{% endmacro %}
