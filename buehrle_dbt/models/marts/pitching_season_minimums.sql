-- What each player needs to qualify in one season (MLB rule). A player in several
-- leagues qualifies with one league's minimum in that league, or else needs the
-- highest of the minimums overall.
with

stints as (

    select
        stats.fangraphs_id,
        stats.season,
        coalesce(teams.league, 'MLB') as league,
        sum(coalesce(stats.outs, 0)) as outs
    from {{ ref('pitching_team_seasons') }} as stats
    left join {{ ref('team_season_leagues') }} as teams
        on stats.season = teams.season
        and stats.team = teams.team
    group by all

),

joined as (

    select
        stints.*,
        coalesce(league.outs_minimum, mlb.outs_minimum) as league_minimum,
        mlb.outs_minimum as mlb_minimum,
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
            min(league_minimum) filter (where outs >= league_minimum),
            max(league_minimum)
        ) as outs_minimum,
        max(mlb_minimum) as mlb_minimum,
        cast(coalesce(sum(outs) filter (where is_negro_league), 0) as bigint) as negro_league_outs
    from joined
    group by fangraphs_id, season

)

select
    fangraphs_id,
    season,
    outs_minimum,
    -- Added up over a range of years to adjust the AL/NL total for this player.
    outs_minimum - mlb_minimum as outs_minimum_over_mlb,
    negro_league_outs
from seasons
