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

    {#- Statcast and pitch models #}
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
        ["stuff_plus", "blank"],
        ["location_plus", "blank"],
        ["pitching_plus", "blank"],
        ["pitchingbot_overall", "wavg", "pitches"],
        ["pitchingbot_stuff", "wavg", "pitches"],
        ["pitchingbot_command", "wavg", "pitches"],
        ["pitchingbot_era", "wavg", "pitches"],
        ["pitchingbot_xrv100", "wavg", "pitches"],
    ]) %}

    {#- League adjusted rates #}
    {% do columns.extend([
        ["k_9_plus", "wavg", "outs"],
        ["bb_9_plus", "wavg", "outs"],
        ["k_bb_plus", "wavg", "outs"],
        ["h_9_plus", "wavg", "outs"],
        ["hr_9_plus", "wavg", "outs"],
        ["avg_plus", "wavg", "tbf - bb - coalesce(hbp, 0)"],
        ["whip_plus", "wavg", "outs"],
        ["babip_plus", "wavg", "tbf - bb - coalesce(hbp, 0) - so - hr"],
        ["lob_pct_plus", "wavg", "outs"],
        ["k_pct_plus", "wavg", "tbf"],
        ["bb_pct_plus", "wavg", "tbf"],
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

    {#- Statcast and pitch models #}
    {% do sources.update({
        "bbe": "case when pitching.season >= 2015 then pitching.events end",
        "hard_swing_rate": "pitching.fast_swing_pct",
        "squared_up_per_contact": "pitching.squared_up_contact_pct",
        "squared_up_per_swing": "pitching.squared_up_swing_pct",
        "blast_per_contact": "pitching.blast_contact_pct",
        "blast_per_swing": "pitching.blast_swing_pct",
        "barrels": "case when pitching.season >= 2015 then pitching.barrels end",
        "barrel_pct": "case when pitching.season >= 2015 then pitching.barrel_pct end",
        "hard_hit": "case when pitching.season >= 2015 then pitching.hard_hit end",
        "hard_hit_pct": "case when pitching.season >= 2015 then pitching.hard_hit_pct end",
        "location_plus": "pitching.sp_location",
        "pitching_plus": "pitching.sp_pitching",
        "pitchingbot_stuff": "pitching.pb_stuff",
        "pitchingbot_command": "pitching.pb_command",
        "pitchingbot_era": "pitching.pb_era",
        "pitchingbot_xrv100": "pitching.pb_x_rv100",
    }) %}

    {#- League adjusted rates #}
    {% do sources.update({
        "k_9_plus": "pitching.k_per_9_plus",
        "bb_9_plus": "pitching.bb_per_9_plus",
        "k_bb_plus": "pitching.k_per_bb_plus",
        "h_9_plus": "pitching.h_per_9_plus",
        "hr_9_plus": "pitching.hr_per_9_plus",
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
