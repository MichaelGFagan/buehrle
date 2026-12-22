-- What each player needs to qualify in one season (MLB rule). A player in several
-- leagues qualifies with one league's minimum in that league, or else needs the
-- highest of the minimums overall.
with

stints as (

    select
        stats.fangraphs_id,
        stats.season,
        coalesce(teams.league, 'MLB') as league,
        sum(coalesce(stats.pa, 0)) as pa, sum(coalesce(stats.ab, 0)) as ab
    from {{ ref('batting_team_seasons') }} as stats
    left join {{ ref('team_season_leagues') }} as teams
        on stats.season = teams.season
        and stats.team = teams.team
    group by all

),

joined as (

    select
        stints.*,
        coalesce(league.pa_minimum, mlb.pa_minimum) as league_minimum,
        mlb.pa_minimum as mlb_minimum,
        coalesce(league.is_negro_league, false) as is_negro_league
    from stints
    left join {{ ref('league_games') }} as league
        on stints.season = league.season
        and stints.league = league.league
    left join {{ ref('league_games') }} as mlb
        on stints.season = mlb.season
        and mlb.league = 'MLB'

),

seasons as (

    select
        fangraphs_id,
        season,
        coalesce(
            min(league_minimum) filter (where pa >= league_minimum),
            max(league_minimum)
        ) as pa_minimum,
        max(mlb_minimum) as mlb_minimum,
        cast(coalesce(sum(ab) filter (where is_negro_league), 0) as bigint) as negro_league_ab
    from joined
    group by fangraphs_id, season

)

select
    fangraphs_id,
    season,
    pa_minimum,
    -- Added up over a range of years to adjust the AL/NL total for this player.
    pa_minimum - mlb_minimum as pa_minimum_over_mlb,
    negro_league_ab
from seasons
