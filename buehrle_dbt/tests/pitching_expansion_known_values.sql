-- Known values of the expansion columns: one single-team season, one
-- multi-team season, and one career per step. Returns one row per failed check.
{% set checks = [] %}

{#- Simple rates and counts #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'k_pct', 0.30278884],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'k_bb_pct', 0.2563081],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'avg', 0.200282087],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'lob_pct', 0.8],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'qs', 22.0],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'k_pct', 0.298921418],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'k_bb_pct', 0.2403698],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'avg', 0.222405272],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'lob_pct', 0.808926081],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'qs', 15.0],
        ['pitching_careers', "fangraphs_id = '3137'", 'k_pct', 0.287992875],
        ['pitching_careers', "fangraphs_id = '3137'", 'k_bb_pct', 0.22208728],
        ['pitching_careers', "fangraphs_id = '3137'", 'avg', 0.219858156],
        ['pitching_careers', "fangraphs_id = '3137'", 'lob_pct', 0.771098345],
        ['pitching_careers', "fangraphs_id = '3137'", 'qs', 302.0],
]) %}

{#- Run estimators #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'xfip', 2.825612265],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'siera', 2.889341563],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'era_minus', 58.996619532],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'era_minus_fip', -0.103979778],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'xfip', 2.995870533],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'siera', 3.093502185],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'era_minus', 77.702479979],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'era_minus_fip', -0.308455094],
        ['pitching_careers', "fangraphs_id = '3137'", 'xfip', 3.413695581],
        ['pitching_careers', "fangraphs_id = '3137'", 'siera', 3.213006909],
        ['pitching_careers', "fangraphs_id = '3137'", 'era_minus', 78.906009004],
        ['pitching_careers', "fangraphs_id = '3137'", 'era_minus_fip', 0.001981954],
]) %}

{#- FanGraphs value #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'rar', 53.991779327],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'ra9_war', 6.682785034],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'start_ip', 192.0],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'rs_per_9', 6.28125],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'rar', 31.276553631],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'ra9_war', 4.166618943],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'start_ip', 162.0],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'rs_per_9', 5.555555556],
        ['pitching_careers', "fangraphs_id = '3137'", 'rar', 669.728875101],
        ['pitching_careers', "fangraphs_id = '3137'", 'ra9_war', 75.741747186],
        ['pitching_careers', "fangraphs_id = '3137'", 'start_ip', 3028.2],
        ['pitching_careers', "fangraphs_id = '3137'", 'rs_per_9', 5.238761894],
]) %}

{#- Baseball Reference value #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'bwar_raa', 42.498],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'bwar_rar', 60.054],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'bwar_ra9', 2.53125],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'bwar_ra9_avg', 4.52334375],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'bwar_waa_win_pct', 0.6611],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'bwar_raa', 17.153],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'bwar_rar', 32.074],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'bwar_ra9', 3.388888889],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'bwar_ra9_avg', 4.341833333],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'bwar_waa_win_pct', 0.568171429],
        ['pitching_careers', "fangraphs_id = '3137'", 'bwar_raa', 420.279],
        ['pitching_careers', "fangraphs_id = '3137'", 'bwar_rar', 703.602],
        ['pitching_careers', "fangraphs_id = '3137'", 'bwar_ra9', 3.502351526],
        ['pitching_careers', "fangraphs_id = '3137'", 'bwar_ra9_avg', 4.743468555],
        ['pitching_careers', "fangraphs_id = '3137'", 'bwar_waa_win_pct', 0.596552894],
]) %}

{#- Win probability #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'wpa', 4.286072254],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'p_li', 0.922377944],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'clutch', 0.473674571],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'gm_li', 0.876832247],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'sd', 0.0],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'wpa', 1.69761622],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'p_li', 0.928521123],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'clutch', 0.52321114],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'gm_li', 0.881021444],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'sd', 0.0],
        ['pitching_careers', "fangraphs_id = '3137'", 'wpa', 36.083183937],
        ['pitching_careers', "fangraphs_id = '3137'", 'p_li', 0.951887509],
        ['pitching_careers', "fangraphs_id = '3137'", 'clutch', 4.046073785],
        ['pitching_careers', "fangraphs_id = '3137'", 'gm_li', 0.862391227],
        ['pitching_careers', "fangraphs_id = '3137'", 'sd', 1.0],
]) %}

{#- Batted balls and plate discipline #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'gb_pct', 0.45702306],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'hr_fb', 0.087719298],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'pull_pct', 0.38669439],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'swing_pct', 0.51605024],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'o_swing_pct', 0.35192563],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'f_strike_pct', 0.68658699],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'swstr_pct', 0.14609484],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'gb_pct', 0.395121951],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'hr_fb', 0.15483871],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'pull_pct', 0.435835351],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'swing_pct', 0.463126685],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'o_swing_pct', 0.329514203],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'f_strike_pct', 0.611710323],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'swstr_pct', 0.133030991],
        ['pitching_careers', "fangraphs_id = '3137'", 'gb_pct', 0.360150279],
        ['pitching_careers', "fangraphs_id = '3137'", 'hr_fb', 0.107926294],
        ['pitching_careers', "fangraphs_id = '3137'", 'pull_pct', 0.395242336],
        ['pitching_careers', "fangraphs_id = '3137'", 'swing_pct', 0.496410805],
        ['pitching_careers', "fangraphs_id = '3137'", 'o_swing_pct', 0.326054805],
        ['pitching_careers', "fangraphs_id = '3137'", 'f_strike_pct', 0.647316006],
        ['pitching_careers', "fangraphs_id = '3137'", 'swstr_pct', 0.132775047],
]) %}

{#- Statcast and pitch models #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'bbe', 481.0],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'ev', 87.446724696],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'barrels', 32.0],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'avg_bat_speed', 71.091530911],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'stuff_plus', 112.193241525],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'location_plus', 100.097556497],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'pitchingbot_stuff', 58.884171433],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'ev90', 104.3],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'bbe', 413.0],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'ev', 88.350223982],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'barrels', 32.0],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'avg_bat_speed', 71.433915396],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'stuff_plus', none],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'location_plus', none],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'pitchingbot_stuff', 43.24550605],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'ev90', none],
        ['pitching_careers', "fangraphs_id = '3137'", 'bbe', 4480.0],
        ['pitching_careers', "fangraphs_id = '3137'", 'ev', 87.451860001],
        ['pitching_careers', "fangraphs_id = '3137'", 'barrels', 327.0],
        ['pitching_careers', "fangraphs_id = '3137'", 'avg_bat_speed', 72.208717429],
        ['pitching_careers', "fangraphs_id = '3137'", 'stuff_plus', none],
        ['pitching_careers', "fangraphs_id = '3137'", 'location_plus', none],
        ['pitching_careers', "fangraphs_id = '3137'", 'pitchingbot_stuff', 52.053628284],
        ['pitching_careers', "fangraphs_id = '3137'", 'ev90', none],
]) %}

{#- League adjusted rates #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'k_9_plus', 123.802327339],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'whip_plus', 73.642637729],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'k_pct_plus', 133.18752064],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'gb_pct_plus', 110.176266583],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'k_9_plus', 125.153489383],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'whip_plus', 84.327531495],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'k_pct_plus', 132.052050805],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'gb_pct_plus', 94.197766242],
        ['pitching_careers', "fangraphs_id = '3137'", 'k_9_plus', 131.044978172],
        ['pitching_careers', "fangraphs_id = '3137'", 'whip_plus', 82.8192497],
        ['pitching_careers', "fangraphs_id = '3137'", 'k_pct_plus', 137.852718421],
        ['pitching_careers', "fangraphs_id = '3137'", 'gb_pct_plus', 82.082246179],
]) %}

{#- Positions, awards, and games finished #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'pos', '1'],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'gf', 0.0],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'pos', '1'],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'gf', 0.0],
        ['pitching_careers', "fangraphs_id = '3137'", 'pos', '1/HR'],
        ['pitching_careers', "fangraphs_id = '3137'", 'gf', 2.0],
]) %}

{#- Season awards #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'awards', 'AS,MVP-7,CYA-1'],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'awards', none],
]) %}

{#- Smaller FanGraphs tables #}
{% do checks.extend([
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'sc_h_swing_pct', 0.74157303],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'sc_z_contact_pct', 0.78971963],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'pi_swing_pct', 0.51515152],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'bptv', 0.0],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'r_tv', -0.12484464],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'p_review', none],
        ['pitching_seasons', "fangraphs_id = '22267' and season = 2024", 'c_correct_pct', none],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'sc_h_swing_pct', 0.734729674],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'sc_z_contact_pct', 0.826495806],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'pi_swing_pct', 0.463857824],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'bptv', 0.0],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'r_tv', 0.0],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'p_review', none],
        ['pitching_seasons', "fangraphs_id = '17479' and season = 2024", 'c_correct_pct', none],
        ['pitching_careers', "fangraphs_id = '3137'", 'sc_h_swing_pct', 0.724268339],
        ['pitching_careers', "fangraphs_id = '3137'", 'sc_z_contact_pct', 0.798006727],
        ['pitching_careers', "fangraphs_id = '3137'", 'pi_swing_pct', 0.496305759],
        ['pitching_careers', "fangraphs_id = '3137'", 'bptv', 3.0],
        ['pitching_careers', "fangraphs_id = '3137'", 'r_tv', -0.071680907],
        ['pitching_careers', "fangraphs_id = '3137'", 'p_review', 0.0],
        ['pitching_careers', "fangraphs_id = '3137'", 'c_correct_pct', 0.428571429],
]) %}

{% for model, filter, column, expected in checks %}
{% if not loop.first %}union all{% endif %}
select '{{ model }} {{ column }} {{ loop.index }}' as failed_check
where not exists (
    select 1
    from {{ ref(model) }}
    where {{ filter }}
        {%- if expected is none %}
        and {{ column }} is null
        {%- elif expected is string %}
        and {{ column }} = '{{ expected }}'
        {%- else %}
        and abs({{ column }} - {{ expected }}) < 0.000001
        {%- endif %}
)
{% endfor %}
