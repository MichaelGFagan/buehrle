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
