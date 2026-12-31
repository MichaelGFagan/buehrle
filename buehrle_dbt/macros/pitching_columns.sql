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

    {#- Win probability #}
    {% do columns.extend([
        ["wpa", "sum"],
        ["pos_wpa", "sum"],
        ["neg_wpa", "sum"],
        ["re24", "sum"],
        ["rew", "sum"],
        ["p_li", "wavg", "tbf"],
        ["wpa_per_li", "sum"],
        ["clutch", "expr", "sum(case when p_li is not null and wpa_per_li is not null then wpa end) / nullif(sum(p_li * tbf) / nullif(sum(case when p_li is not null then tbf end), 0), 0) - sum(case when p_li is not null and wpa is not null then wpa_per_li end)"],
        ["gm_li", "wavg", "g"],
        ["in_li", "wavg", "g"],
        ["ex_li", "wavg", "g"],
        ["sd", "count"],
        ["md", "count"],
    ]) %}

    {#- Batted balls and plate discipline #}
    {% do columns.extend([
        ["gb", "count"],
        ["fb", "count"],
        ["ld", "count"],
        ["iffb", "count"],
        ["ifh", "count"],
        ["bu", "count"],
        ["buh", "count"],
        ["pull", "count"],
        ["cent", "count"],
        ["oppo", "count"],
        ["soft", "count"],
        ["med", "count"],
        ["hard", "count"],
        ["gb_pct", "ratio", "gb", "gb + fb + ld"],
        ["fb_pct", "ratio", "fb", "gb + fb + ld"],
        ["ld_pct", "ratio", "ld", "gb + fb + ld"],
        ["iffb_pct", "ratio", "iffb", "fb"],
        ["ifh_pct", "ratio", "ifh", "gb"],
        ["buh_pct", "ratio", "buh", "bu"],
        ["gb_fb", "ratio", "gb", "fb"],
        ["hr_fb", "ratio", "hr", "fb"],
        ["pull_pct", "ratio", "pull", "pull + cent + oppo"],
        ["cent_pct", "ratio", "cent", "pull + cent + oppo"],
        ["oppo_pct", "ratio", "oppo", "pull + cent + oppo"],
        ["soft_pct", "ratio", "soft", "soft + med + hard"],
        ["med_pct", "ratio", "med", "soft + med + hard"],
        ["hard_pct", "ratio", "hard", "soft + med + hard"],
        ["pitches", "count"],
        ["balls", "count"],
        ["strikes", "count"],
        ["o_swing_pct", "wavg", "pitches * (1 - zone_pct)"],
        ["z_swing_pct", "wavg", "pitches * zone_pct"],
        ["swing_pct", "wavg", "pitches"],
        ["o_contact_pct", "wavg", "pitches * (1 - zone_pct) * o_swing_pct"],
        ["z_contact_pct", "wavg", "pitches * zone_pct * z_swing_pct"],
        ["contact_pct", "wavg", "pitches * swing_pct"],
        ["zone_pct", "wavg", "pitches"],
        ["f_strike_pct", "wavg", "tbf"],
        ["swstr_pct", "wavg", "pitches"],
        ["cstr_pct", "wavg", "pitches"],
        ["csw_pct", "wavg", "pitches"],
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

    {#- Baseball Reference value #}
    {% do columns.extend([
        ["bwar_rep", "sum"],
        ["bwar_waa", "sum"],
        ["bwar_waa_adj", "sum"],
        ["bwar_raa", "sum"],
        ["bwar_rar", "sum"],
        ["bwar_waa_win_pct", "wavg", "g"],
        ["bwar_ra9", "wavg", "outs"],
        ["bwar_ra9_opp", "wavg", "outs"],
        ["bwar_ra9_def", "wavg", "outs"],
        ["bwar_ra9_role", "wavg", "outs"],
        ["bwar_ppf", "wavg", "outs"],
        ["bwar_ra9_avg", "wavg", "outs"],
    ]) %}

    {{ return(columns) }}
{% endmacro %}

{% macro pitching_bref_sources() %}
    {% set sources = {} %}

    {#- Baseball Reference value #}
    {% do sources.update({
        "outs": "i_pouts",
        "bwar_waa_adj": "waa_adj",
        "bwar_raa": "runs_above_avg",
        "bwar_rar": "runs_above_rep",
        "bwar_waa_win_pct": "waa_win_perc",
        "bwar_ra9": "27.0 * ra / nullif(i_pouts, 0)",
        "bwar_ra9_opp": "27.0 * x_ra / nullif(i_pouts, 0)",
        "bwar_ra9_def": "27.0 * x_ra_def_pitcher / nullif(i_pouts, 0)",
        "bwar_ra9_role": "27.0 * x_ra_sprp_adj / nullif(i_pouts, 0)",
        "bwar_ppf": "ppf_custom",
        "bwar_ra9_avg": "27.0 * x_ra_final / nullif(i_pouts, 0)",
    }) %}

    {{ return(sources) }}
{% endmacro %}
