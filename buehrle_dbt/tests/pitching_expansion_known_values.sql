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
