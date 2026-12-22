-- Games and rate stat minimums for each season and league. The MLB row is for the
-- AL and NL together (NA before 1876). Leaderboards use it for seasons a player missed.
with

team_games as (

    select season, league, games from {{ ref('team_season_leagues') }}
    where has_own_league and games > 0

),

leagues as (

    select
        team_games.season,
        team_games.league,
        -- Negro Leagues use MLB's published games. The data has fewer.
        coalesce(max(negro.games), median(team_games.games)) as games
    from team_games
    left join {{ ref('negro_league_games') }} as negro
        on team_games.season = negro.season
        and team_games.league = negro.league
    group by team_games.season, team_games.league

    union all

    select season, 'MLB' as league, median(games) as games
    from team_games
    where league in ('AL', 'NL', 'NA')
    group by season

)

select
    season,
    league,
    games,
    cast(round(3.1 * games) as bigint) as pa_minimum,
    cast(round(3.0 * games) as bigint) as outs_minimum,
    league in (select league from {{ ref('negro_league_games') }}) as is_negro_league
from leagues
