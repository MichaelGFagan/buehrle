-- Baseball Reference "Standard Batting" rows, one per player and season. A player
-- with more than one team gets a total row: team is 2TM, 3TM, and so on.
with

grouped as (

    select
        fangraphs_id,
        max(chadwick_person_key) as chadwick_person_key,
        max(bbref_id) as bbref_id,
        max(mlbam_id) as mlbam_id,
        max(retro_id) as retro_id,
        max(player_name) as player_name,
        season,
        max(age) as age,
        count(distinct team) as team_count,
        min(team) as team_single,
        case when count(distinct league) = 1 then min(league) else 'MLB' end as league,
        {{ batting_sums() }}
    from {{ ref('batting_team_seasons') }}
    group by fangraphs_id, season

)

select
    fangraphs_id,
    chadwick_person_key,
    bbref_id,
    mlbam_id,
    retro_id,
    player_name,
    season,
    age,
    case when team_count = 1 then team_single else team_count || 'TM' end as team,
    league,
    team_count,
    g, pa, ab, r, h, doubles, triples, hr, rbi, sb, cs, bb, so, tb, gdp, hbp, sh, sf, ibb,
    {{ batting_rates() }},
    bwar,
    fwar
from grouped
