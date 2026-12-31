-- Games finished in pitching_team_seasons add up to the value in pitching_seasons.
with

team_totals as (

    select fangraphs_id, season, sum(gf) as gf
    from {{ ref('pitching_team_seasons') }}
    group by fangraphs_id, season

)

select team_totals.fangraphs_id, team_totals.season
from team_totals
inner join {{ ref('pitching_seasons') }} as seasons
    on team_totals.fangraphs_id = seasons.fangraphs_id
    and team_totals.season = seasons.season
where team_totals.gf is distinct from seasons.gf
