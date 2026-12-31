-- Known values of the expansion columns: one single-team season, one
-- multi-team season, and one career per step. Returns one row per failed check.
{% set checks = [] %}

{#- Simple rates #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'singles', 85.0],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'iso', 0.379248659],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'babip', 0.367469879],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'bb_pct', 0.188920454],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'tto_pct', 0.51420455],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'singles', 73.0],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'iso', 0.209923664],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'babip', 0.249376559],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'bb_pct', 0.203313253],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'tto_pct', 0.388554217],
        ['batting_careers', "fangraphs_id = '10155'", 'singles', 1046.0],
        ['batting_careers', "fangraphs_id = '10155'", 'iso', 0.268364198],
        ['batting_careers', "fangraphs_id = '10155'", 'babip', 0.338540452],
        ['batting_careers', "fangraphs_id = '10155'", 'bb_pct', 0.14980222],
        ['batting_careers', "fangraphs_id = '10155'", 'tto_pct', 0.437412275],
]) %}

{#- FanGraphs value #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'wrc', 176.0],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'off_runs', 95.110772579],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'def_runs', -9.658284664],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'spd', 3.920110021],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'wrc', 111.0],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'off_runs', 33.142839474],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'def_runs', -20.973437071],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'spd', none],
        ['batting_careers', "fangraphs_id = '10155'", 'wrc', 1485.0],
        ['batting_careers', "fangraphs_id = '10155'", 'off_runs', 629.173030424],
        ['batting_careers', "fangraphs_id = '10155'", 'def_runs', -17.816339463],
        ['batting_careers', "fangraphs_id = '10155'", 'spd', none],
]) %}

{#- Baseball Reference value #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'bwar_off', 11.74],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'bwar_raa', 86.4],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'bwar_runs_bat', 95.91],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'bwar_waa_win_pct', 0.5549],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'bwar_off', 5.65],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'bwar_raa', 31.9],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'bwar_runs_bat', 38.7],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'bwar_waa_win_pct', 0.521612418],
        ['batting_careers', "fangraphs_id = '10155'", 'bwar_off', 93.21],
        ['batting_careers', "fangraphs_id = '10155'", 'bwar_raa', 641.4],
        ['batting_careers', "fangraphs_id = '10155'", 'bwar_runs_bat', 600.2],
        ['batting_careers', "fangraphs_id = '10155'", 'bwar_waa_win_pct', 0.536101453],
]) %}

{#- Win probability #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'wpa', 6.172044754],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'p_li', 0.921447337],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'clutch', -2.774946382],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'wpa', 1.3171435],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'p_li', 0.907215956],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'clutch', -1.628435474],
        ['batting_careers', "fangraphs_id = '10155'", 'wpa', 54.157176375],
        ['batting_careers', "fangraphs_id = '10155'", 'p_li', 0.970668117],
        ['batting_careers', "fangraphs_id = '10155'", 'clutch', -9.811873791],
]) %}

{#- Batted balls #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'gb', 119.0],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'gb_pct', 0.305128205],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'hr_fb', 0.322222222],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'pull_pct', 0.4],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'hard_pct', 0.47692308],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'gb', 201.0],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'gb_pct', 0.470725995],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'hr_fb', 0.171974522],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'pull_pct', 0.380841121],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'hard_pct', 0.294392523],
        ['batting_careers', "fangraphs_id = '10155'", 'gb', 1652.0],
        ['batting_careers', "fangraphs_id = '10155'", 'gb_pct', 0.350966645],
        ['batting_careers', "fangraphs_id = '10155'", 'hr_fb', 0.211309524],
        ['batting_careers', "fangraphs_id = '10155'", 'pull_pct', 0.382608696],
        ['batting_careers', "fangraphs_id = '10155'", 'hard_pct', 0.391516437],
]) %}

{#- Plate discipline #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'pitches', 2887.0],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'swing_pct', 0.42010399],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'o_swing_pct', 0.21256606],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'contact_pct', 0.7120462],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'zone_pct', 0.40970537],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'pitches', 2765.0],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'swing_pct', 0.352622059],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'o_swing_pct', 0.198691258],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'contact_pct', 0.829743594],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'zone_pct', 0.392043401],
        ['batting_careers', "fangraphs_id = '10155'", 'pitches', 33530.0],
        ['batting_careers', "fangraphs_id = '10155'", 'swing_pct', 0.389606422],
        ['batting_careers', "fangraphs_id = '10155'", 'o_swing_pct', 0.231686849],
        ['batting_careers', "fangraphs_id = '10155'", 'contact_pct', 0.79687039],
        ['batting_careers', "fangraphs_id = '10155'", 'zone_pct', 0.42960492],
]) %}

{#- Statcast stats #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'bbe', 391.0],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'ev', 96.230589251],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'max_ev', 117.5],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'barrels', 105.0],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'xwoba', 0.480939529],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'avg_bat_speed', 77.146851795],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'ev90', 111.4],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'bbe', 412.0],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'ev', 89.730040916],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'max_ev', 110.1],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'barrels', 40.0],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'xwoba', 0.316786104],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'avg_bat_speed', 71.947802523],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'ev90', none],
        ['batting_careers', "fangraphs_id = '10155'", 'bbe', 3308.0],
        ['batting_careers', "fangraphs_id = '10155'", 'ev', 91.125565986],
        ['batting_careers', "fangraphs_id = '10155'", 'max_ev', 118.0],
        ['batting_careers', "fangraphs_id = '10155'", 'barrels', 538.0],
        ['batting_careers', "fangraphs_id = '10155'", 'xwoba', 0.412924083],
        ['batting_careers', "fangraphs_id = '10155'", 'avg_bat_speed', 74.493101755],
        ['batting_careers', "fangraphs_id = '10155'", 'ev90', none],
]) %}

{#- League adjusted rates #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'avg_plus', 134.327089477],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'bb_pct_plus', 232.530881191],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'babip_plus', 128.67229885],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'pull_pct_plus', 98.008240513],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'hard_pct_plus', 153.886688285],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'avg_plus', 99.756820447],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'bb_pct_plus', 243.32487948],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'babip_plus', 85.629733712],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'pull_pct_plus', 93.533237673],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'hard_pct_plus', 97.074633096],
        ['batting_careers', "fangraphs_id = '10155'", 'avg_plus', 115.257873801],
        ['batting_careers', "fangraphs_id = '10155'", 'bb_pct_plus', 182.2101143],
        ['batting_careers', "fangraphs_id = '10155'", 'babip_plus', 114.84305173],
        ['batting_careers', "fangraphs_id = '10155'", 'pull_pct_plus', 93.578894251],
        ['batting_careers', "fangraphs_id = '10155'", 'hard_pct_plus', 124.411657722],
]) %}

{#- Positions, awards, and games finished #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'pos', '8D/97'],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'pos', '*9/DH'],
        ['batting_careers', "fangraphs_id = '10155'", 'pos', '8D79H/R'],
]) %}

{#- Season awards #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'awards', 'AS,MVP-1,SS'],
        ['batting_seasons', "fangraphs_id = '20123' and season = 2022", 'awards', 'AS,SS'],
]) %}

{#- Smaller FanGraphs tables #}
{% do checks.extend([
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'sc_h_swing_pct', 0.78426052],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'sc_z_contact_pct', 0.79569892],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'pi_swing_pct', 0.41984733],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'bptv', 0.0],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'r_tv', 0.163204193],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'b_review', none],
        ['batting_seasons', "fangraphs_id = '15640' and season = 2024", 'c_correct_pct', none],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'sc_h_swing_pct', 0.713181837],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'sc_z_contact_pct', 0.795464911],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'pi_swing_pct', 0.466326222],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'bptv', 0.0],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'r_tv', 0.143224433],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'b_review', none],
        ['batting_seasons', "fangraphs_id = '20454' and season = 2024", 'c_correct_pct', none],
        ['batting_careers', "fangraphs_id = '10155'", 'sc_h_swing_pct', 0.644366438],
        ['batting_careers', "fangraphs_id = '10155'", 'sc_z_contact_pct', 0.860363104],
        ['batting_careers', "fangraphs_id = '10155'", 'pi_swing_pct', 0.389318071],
        ['batting_careers', "fangraphs_id = '10155'", 'bptv', 0.0],
        ['batting_careers', "fangraphs_id = '10155'", 'r_tv', 0.059387855],
        ['batting_careers', "fangraphs_id = '10155'", 'b_review', 14.0],
        ['batting_careers', "fangraphs_id = '10155'", 'c_correct_pct', 0.473684211],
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
