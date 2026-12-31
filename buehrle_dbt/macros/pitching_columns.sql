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

    {#- Run estimators #}
    {% do columns.extend([
        ["xfip", "wavg", "outs"],
        ["siera", "wavg", "outs"],
        ["xera", "wavg", "outs"],
        ["tera", "wavg", "outs"],
        ["kw_era", "wavg", "outs"],
        ["era_minus", "wavg", "outs"],
        ["fip_minus", "wavg", "outs"],
        ["xfip_minus", "wavg", "outs"],
        ["era_minus_fip", "expr", "9 * sum(er) / nullif(sum(outs) / 3.0, 0) - sum(fip * outs) / nullif(sum(case when fip is not null then outs end), 0)"],
    ]) %}

    {#- FanGraphs value #}
    {% do columns.extend([
        ["rar", "sum"],
        ["ra9_war", "sum"],
        ["lob_wins", "sum"],
        ["bip_wins", "sum"],
        ["dollars", "sum"],
        ["starting", "sum"],
        ["relieving", "sum"],
        ["start_ip", "expr", "floor(sum(floor(start_ip) * 3 + round((start_ip - floor(start_ip)) * 10)) / 3) + (sum(floor(start_ip) * 3 + round((start_ip - floor(start_ip)) * 10)) % 3) / 10.0"],
        ["relief_ip", "expr", "floor(sum(floor(relief_ip) * 3 + round((relief_ip - floor(relief_ip)) * 10)) / 3) + (sum(floor(relief_ip) * 3 + round((relief_ip - floor(relief_ip)) * 10)) % 3) / 10.0"],
        ["rs", "count"],
        ["rs_per_9", "ratio", "9 * rs", "outs / 3.0"],
    ]) %}

    {{ return(columns) }}
{% endmacro %}

{#- FanGraphs columns that are renamed or computed from the staging model. -#}
{% macro pitching_fangraphs_sources() %}
    {% set sources = {} %}

    {#- Run estimators #}
    {% do sources.update({
        "xfip_minus": "pitching.x_fip_minus",
    }) %}

    {#- FanGraphs value #}
    {% do sources.update({
        "start_ip": "round(pitching.start_ip, 1)",
        "relief_ip": "round(pitching.relief_ip, 1)",
    }) %}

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
