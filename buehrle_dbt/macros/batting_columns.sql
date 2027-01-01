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

    {#- Batted balls #}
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
    ]) %}

    {#- Plate discipline #}
    {% do columns.extend([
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
        ["f_strike_pct", "wavg", "pa"],
        ["swstr_pct", "wavg", "pitches"],
        ["cstr_pct", "wavg", "pitches"],
        ["csw_pct", "wavg", "pitches"],
    ]) %}

    {#- Statcast stats #}
    {% do columns.extend([
        ["bbe", "count"],
        ["ev", "wavg", "bbe"],
        ["max_ev", "max"],
        ["ev90", "blank"],
        ["la", "wavg", "bbe"],
        ["barrels", "count"],
        ["barrel_pct", "ratio", "barrels", "bbe"],
        ["hard_hit", "count"],
        ["hard_hit_pct", "ratio", "hard_hit", "bbe"],
        ["xba", "wavg", "ab"],
        ["xslg", "wavg", "ab"],
        ["xwoba", "wavg", "ab + bb - coalesce(ibb, 0) + coalesce(sf, 0) + coalesce(hbp, 0)"],
        ["competitive_swings", "count"],
        ["swords", "count"],
        ["avg_bat_speed", "wavg", "competitive_swings"],
        ["swing_length", "wavg", "competitive_swings"],
        ["hard_swing_rate", "wavg", "competitive_swings"],
        ["squared_up_per_contact", "wavg", "competitive_swings"],
        ["squared_up_per_swing", "wavg", "competitive_swings"],
        ["blast_per_contact", "wavg", "competitive_swings"],
        ["blast_per_swing", "wavg", "competitive_swings"],
        ["tilt", "wavg", "competitive_swings"],
        ["attack_angle", "wavg", "competitive_swings"],
        ["attack_direction", "wavg", "competitive_swings"],
        ["ideal_attack_angle_pct", "wavg", "competitive_swings"],
        ["depth_in_box", "wavg", "competitive_swings"],
        ["distance_off_plate", "wavg", "competitive_swings"],
    ]) %}

    {#- League adjusted rates #}
    {% do columns.extend([
        ["avg_plus", "wavg", "ab"],
        ["bb_pct_plus", "wavg", "pa"],
        ["k_pct_plus", "wavg", "pa"],
        ["obp_plus", "wavg", "pa"],
        ["slg_plus", "wavg", "ab"],
        ["iso_plus", "wavg", "ab"],
        ["babip_plus", "wavg", "ab - so - hr + coalesce(sf, 0)"],
        ["ld_pct_plus", "wavg", "gb + fb + ld"],
        ["gb_pct_plus", "wavg", "gb + fb + ld"],
        ["fb_pct_plus", "wavg", "gb + fb + ld"],
        ["hrfb_pct_plus", "wavg", "fb"],
        ["pull_pct_plus", "wavg", "pull + cent + oppo"],
        ["cent_pct_plus", "wavg", "pull + cent + oppo"],
        ["oppo_pct_plus", "wavg", "pull + cent + oppo"],
        ["soft_pct_plus", "wavg", "soft + med + hard"],
        ["med_pct_plus", "wavg", "soft + med + hard"],
        ["hard_pct_plus", "wavg", "soft + med + hard"],
    ]) %}

    {#- Smaller FanGraphs tables #}
    {% do columns.extend([
        ["sc_h_zone_pct", "wavg", "pitches"],
        ["sc_h_swing_pct", "wavg", "pitches * sc_h_zone_pct"],
        ["sc_h_contact_pct", "wavg", "pitches * sc_h_zone_pct * sc_h_swing_pct"],
        ["sc_s_zone_pct", "wavg", "pitches"],
        ["sc_s_swing_pct", "wavg", "pitches * sc_s_zone_pct"],
        ["sc_s_contact_pct", "wavg", "pitches * sc_s_zone_pct * sc_s_swing_pct"],
        ["sc_c_zone_pct", "wavg", "pitches"],
        ["sc_c_swing_pct", "wavg", "pitches * sc_c_zone_pct"],
        ["sc_c_contact_pct", "wavg", "pitches * sc_c_zone_pct * sc_c_swing_pct"],
        ["sc_w_zone_pct", "wavg", "pitches"],
        ["sc_w_swing_pct", "wavg", "pitches * sc_w_zone_pct"],
        ["sc_w_contact_pct", "wavg", "pitches * sc_w_zone_pct * sc_w_swing_pct"],
        ["sc_si_zone_pct", "wavg", "pitches"],
        ["sc_si_swing_pct", "wavg", "pitches * sc_si_zone_pct"],
        ["sc_si_contact_pct", "wavg", "pitches * sc_si_zone_pct * sc_si_swing_pct"],
        ["sc_so_zone_pct", "wavg", "pitches"],
        ["sc_so_swing_pct", "wavg", "pitches * sc_so_zone_pct"],
        ["sc_so_contact_pct", "wavg", "pitches * sc_so_zone_pct * sc_so_swing_pct"],
        ["sc_z_zone_pct", "wavg", "pitches"],
        ["sc_z_swing_pct", "wavg", "pitches * sc_z_zone_pct"],
        ["sc_z_contact_pct", "wavg", "pitches * sc_z_zone_pct * sc_z_swing_pct"],
        ["sc_o_zone_pct", "wavg", "pitches"],
        ["sc_o_swing_pct", "wavg", "pitches * sc_o_zone_pct"],
        ["sc_o_contact_pct", "wavg", "pitches * sc_o_zone_pct * sc_o_swing_pct"],
        ["pi_o_swing_pct", "wavg", "pitches * (1 - pi_zone_pct)"],
        ["pi_z_swing_pct", "wavg", "pitches * pi_zone_pct"],
        ["pi_swing_pct", "wavg", "pitches"],
        ["pi_o_contact_pct", "wavg", "pitches * (1 - pi_zone_pct) * pi_o_swing_pct"],
        ["pi_z_contact_pct", "wavg", "pitches * pi_zone_pct * pi_z_swing_pct"],
        ["pi_contact_pct", "wavg", "pitches * pi_swing_pct"],
        ["pi_zone_pct", "wavg", "pitches"],
        ["pi_pace", "wavg", "pitches"],
        ["pptv", "count"],
        ["r_pptv", "sum"],
        ["cptv", "count"],
        ["r_cptv", "sum"],
        ["bptv", "count"],
        ["r_bptv", "sum"],
        ["dsv", "count"],
        ["r_dsv", "sum"],
        ["dgv", "count"],
        ["r_dgv", "sum"],
        ["btv", "count"],
        ["r_btv", "sum"],
        ["ebv", "count"],
        ["esv", "count"],
        ["r_f_team_v", "sum"],
        ["r_b_team_v", "sum"],
        ["r_tv", "sum"],
        ["b_review", "count"],
        ["b_overturned", "count"],
        ["b_correct_pct", "ratio", "b_overturned", "b_review"],
        ["w_b_review", "sum"],
        ["p_review", "count"],
        ["p_overturned", "count"],
        ["p_correct_pct", "ratio", "p_overturned", "p_review"],
        ["w_p_review", "sum"],
        ["c_review", "count"],
        ["c_overturned", "count"],
        ["c_correct_pct", "ratio", "c_overturned", "c_review"],
        ["w_c_review", "sum"],
        ["as_c_review", "count"],
        ["as_c_overturned", "count"],
        ["as_c_correct_pct", "ratio", "as_c_overturned", "as_c_review"],
        ["w_as_c_review", "sum"],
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

    {#- Statcast stats #}
    {% do sources.update({
        "bbe": "case when batting.season >= 2015 then batting.events end",
        "hard_swing_rate": "batting.fast_swing_pct",
        "squared_up_per_contact": "batting.squared_up_contact_pct",
        "squared_up_per_swing": "batting.squared_up_swing_pct",
        "blast_per_contact": "batting.blast_contact_pct",
        "blast_per_swing": "batting.blast_swing_pct",
        "barrels": "case when batting.season >= 2015 then batting.barrels end",
        "barrel_pct": "case when batting.season >= 2015 then batting.barrel_pct end",
        "hard_hit": "case when batting.season >= 2015 then batting.hard_hit end",
        "hard_hit_pct": "case when batting.season >= 2015 then batting.hard_hit_pct end",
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
