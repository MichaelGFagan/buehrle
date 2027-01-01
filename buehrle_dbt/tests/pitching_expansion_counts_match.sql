-- Every expansion count in pitching_team_seasons adds up to the value in
-- pitching_seasons. Returns the player seasons and columns that do not.
{% set columns = [] %}
{% for column in pitching_fangraphs_columns() + pitching_bref_columns() if column[1] == 'count' %}
    {% do columns.append(column[0]) %}
{% endfor %}

with

team_totals as (

    select
        fangraphs_id,
        season
        {%- for name in columns %}
        , sum({{ name }}) as {{ name }}
        {%- endfor %}
    from {{ ref('pitching_team_seasons') }}
    group by fangraphs_id, season

)

select
    team_totals.fangraphs_id,
    team_totals.season
from team_totals
inner join {{ ref('pitching_seasons') }} as seasons
    on team_totals.fangraphs_id = seasons.fangraphs_id
    and team_totals.season = seasons.season
where false
    {%- for name in columns %}
    or team_totals.{{ name }} is distinct from seasons.{{ name }}
    {%- endfor %}
