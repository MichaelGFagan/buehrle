{#- Expansion columns of the batting marts. See column_totals.sql for the format. -#}

{% macro batting_fangraphs_columns() %}
    {% set columns = [] %}

    {#- Simple rates #}
    {% do columns.extend([
        ["singles", "count"],
        ["iso", "ratio", "doubles + 2 * triples + 3 * hr", "ab"],
        ["babip", "ratio", "h - hr", "ab - so - hr + coalesce(sf, 0)"],
        ["bb_pct", "ratio", "bb", "pa"],
        ["k_pct", "ratio", "so", "pa"],
        ["bb_k", "ratio", "bb", "so"],
        ["hr_pct", "ratio", "hr", "pa"],
        ["sb_pct", "ratio", "sb", "sb + cs"],
        ["tto_pct", "ratio", "hr + bb + so", "pa"],
    ]) %}

    {#- FanGraphs value #}
    {% do columns.extend([
        ["wrc", "count"],
        ["wraa", "sum"],
        ["bat_runs", "sum"],
        ["bsr", "sum"],
        ["wsb", "sum"],
        ["ubr", "sum"],
        ["xbr", "sum"],
        ["wgdp", "sum"],
        ["fld_runs", "sum"],
        ["pos_runs", "sum"],
        ["rep_runs", "sum"],
        ["lg_runs", "sum"],
        ["off_runs", "sum"],
        ["def_runs", "sum"],
        ["rar", "sum"],
        ["dollars", "sum"],
        ["spd", "blank"],
    ]) %}

    {#- Win probability #}
    {% do columns.extend([
        ["wpa", "sum"],
        ["pos_wpa", "sum"],
        ["neg_wpa", "sum"],
        ["re24", "sum"],
        ["rew", "sum"],
        ["p_li", "wavg", "pa"],
        ["wpa_per_li", "sum"],
        ["clutch", "expr", "sum(case when p_li is not null and wpa_per_li is not null then wpa end) / nullif(sum(p_li * pa) / nullif(sum(case when p_li is not null then pa end), 0), 0) - sum(case when p_li is not null and wpa is not null then wpa_per_li end)"],
    ]) %}

    {{ return(columns) }}
{% endmacro %}

{#- FanGraphs columns that are renamed or computed from the staging model. -#}
{% macro batting_fangraphs_sources() %}
    {% set sources = {} %}

    {#- Simple rates #}
    {% do sources.update({
        "hr_pct": "batting.hr / nullif(batting.pa, 0)",
        "sb_pct": "batting.sb / nullif(batting.sb + batting.cs, 0)",
    }) %}

    {{ return(sources) }}
{% endmacro %}

{% macro batting_bref_columns() %}
    {% set columns = [] %}

    {#- Baseball Reference value #}
    {% do columns.extend([
        ["bwar_off", "sum"],
        ["bwar_def", "sum"],
        ["bwar_waa", "sum"],
        ["bwar_raa", "sum"],
        ["bwar_rar", "sum"],
        ["bwar_runs_bat", "sum"],
        ["bwar_runs_br", "sum"],
        ["bwar_runs_dp", "sum"],
        ["bwar_runs_field", "sum"],
        ["bwar_runs_position", "sum"],
        ["bwar_runs_replacement", "sum"],
        ["bwar_waa_win_pct", "wavg", "g"],
    ]) %}

    {{ return(columns) }}
{% endmacro %}

{% macro batting_bref_sources() %}
    {% set sources = {} %}

    {#- Baseball Reference value #}
    {% do sources.update({
        "bwar_raa": "runs_above_avg",
        "bwar_rar": "runs_above_rep",
        "bwar_waa_win_pct": "waa_win_perc",
    }) %}

    {{ return(sources) }}
{% endmacro %}
