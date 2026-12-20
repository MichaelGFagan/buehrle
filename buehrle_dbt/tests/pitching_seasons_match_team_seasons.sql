-- For each player and season, tbf, outs, and bwar in pitching_team_seasons add up
-- to the values in pitching_seasons. Returns the rows that do not.
with

team_totals as (

    select
        fangraphs_id,
        season,
        sum(tbf) as tbf,
        sum(outs) as outs,
        sum(bwar) as bwar
    from {{ ref('pitching_team_seasons') }}
    group by fangraphs_id, season

)

select
    team_totals.fangraphs_id,
    team_totals.season,
    team_totals.tbf as team_tbf,
    seasons.tbf as season_tbf,
    team_totals.outs as team_outs,
    seasons.outs as season_outs,
    team_totals.bwar as team_bwar,
    seasons.bwar as season_bwar
from team_totals
inner join {{ ref('pitching_seasons') }} as seasons
    on team_totals.fangraphs_id = seasons.fangraphs_id
    and team_totals.season = seasons.season
where coalesce(team_totals.tbf, 0) != coalesce(seasons.tbf, 0)
    or team_totals.outs != seasons.outs
    or abs(coalesce(team_totals.bwar, 0) - coalesce(seasons.bwar, 0)) > 0.0001
