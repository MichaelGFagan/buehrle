-- Baseball Reference "Standard Batting" rows, one per player and season. A player
-- with more than one team gets a total row: team is 2TM, 3TM, and so on.
{% set fg_columns = batting_fangraphs_columns() %}
{% set bref_columns = batting_bref_columns() %}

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
        {{- total_columns(fg_columns, keep_single=true) }}
        {{- total_columns(bref_columns, keep_single=true) }}
    from {{ ref('batting_team_seasons') }}
    group by fangraphs_id, season

)

select
    grouped.fangraphs_id,
    chadwick_person_key,
    grouped.bbref_id,
    mlbam_id,
    retro_id,
    player_name,
    grouped.season,
    age,
    case when team_count = 1 then team_single else team_count || 'TM' end as team,
    league,
    team_count,
    g, pa, ab, r, h, doubles, triples, hr, rbi, sb, cs, bb, so, tb, gdp, hbp, sh, sf, ibb,
    {{ batting_rates() }},
    bwar,
    fwar,
    -- Totals that the leaderboard metrics add up.
    tob_lg, tb_lg, woba_weighted, woba_weight, wrc_plus_weighted, wrc_plus_weight,
    pa_minimum, pa_minimum_over_mlb, negro_league_ab
    {{- column_names(fg_columns) }}
    {{- column_names(bref_columns) }}
    , positions.pos
    , awards.awards
from grouped
left join {{ ref('batting_season_minimums') }} as minimums
    using (fangraphs_id, season)
left join {{ ref('int_player_positions') }} as positions
    on positions.grain = 'season'
    and grouped.bbref_id = positions.bbref_id
    and grouped.season = positions.season
left join {{ ref('int_player_awards') }} as awards
    on grouped.bbref_id = awards.bbref_id
    and grouped.season = awards.season
