-- One row per team and season, with its league and games played.
-- Some rows have no league. The league then comes from the team: 1871-1875 is the
-- National Association (NA), else the team's league in the nearest season.
with

team_rows as (

    select season, team, league, w + l as decisions from {{ ref('pitching_team_seasons') }}
    union all
    select season, team, league, null as decisions from {{ ref('batting_team_seasons') }}

),

teams as (

    select
        season,
        team,
        coalesce(max(league), case when season <= 1875 then 'NA' end) as own_league,
        -- Every game gives one pitcher a win or a loss (ties aside).
        sum(decisions) as games
    from team_rows
    where team is not null
    group by season, team

)

select
    teams.season,
    teams.team,
    coalesce(teams.own_league, nearest.own_league) as league,
    teams.own_league is not null as has_own_league,
    teams.games
from teams
left join teams as nearest
    on teams.team = nearest.team
    and nearest.own_league is not null
qualify row_number() over (
    partition by teams.season, teams.team
    order by abs(nearest.season - teams.season), nearest.season
) = 1
