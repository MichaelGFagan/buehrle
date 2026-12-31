{#- Expansion columns of the pitching marts. See column_totals.sql for the format. -#}

{% macro pitching_fangraphs_columns() %}
    {% set columns = [] %}

    {#- Simple rates and counts #}
    {% do columns.extend([
        ["k_pct", "ratio", "so", "tbf"],
        ["bb_pct", "ratio", "bb", "tbf"],
        ["k_bb_pct", "ratio", "so - bb", "tbf"],
        ["avg", "wavg", "tbf - bb - coalesce(hbp, 0)"],
        ["babip", "wavg", "tbf - bb - coalesce(hbp, 0) - so - hr"],
        ["lob_pct", "ratio", "h + bb + coalesce(hbp, 0) - r", "h + bb + coalesce(hbp, 0) - 1.4 * hr"],
        ["tto_pct", "ratio", "hr + bb + so", "tbf"],
        ["qs", "count"],
        ["hld", "count"],
        ["bs", "count"],
    ]) %}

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
