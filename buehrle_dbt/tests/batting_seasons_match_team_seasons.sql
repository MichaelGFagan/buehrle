-- For each player and season, pa and bwar in batting_team_seasons add up to the
-- values in batting_seasons. Returns the rows that do not.
with

team_totals as (

    select
        fangraphs_id,
        season,
        sum(pa) as pa,
        sum(bwar) as bwar
    from {{ ref('batting_team_seasons') }}
    group by fangraphs_id, season

)

select
    team_totals.fangraphs_id,
    team_totals.season,
    team_totals.pa as team_pa,
    seasons.pa as season_pa,
    team_totals.bwar as team_bwar,
    seasons.bwar as season_bwar
from team_totals
inner join {{ ref('batting_seasons') }} as seasons
    on team_totals.fangraphs_id = seasons.fangraphs_id
    and team_totals.season = seasons.season
where team_totals.pa != seasons.pa
    or abs(coalesce(team_totals.bwar, 0) - coalesce(seasons.bwar, 0)) > 0.0001
