-- Baseball Reference "Standard Pitching" rows, one per player and season. A player
-- with more than one team gets a total row: team is 2TM, 3TM, and so on.
{% set fg_columns = pitching_fangraphs_columns() %}
{% set bref_columns = pitching_bref_columns() %}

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
        {{ pitching_sums() }}
        , cast(sum(gf) as bigint) as gf
        {{- total_columns(fg_columns, keep_single=true) }}
        {{- total_columns(bref_columns, keep_single=true) }}
    from {{ ref('pitching_team_seasons') }}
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
    w, l, g, gs, cg, sho, sv,
    {{ pitching_rates() }},
    h, r, er, hr, bb, ibb, so, hbp, bk, wp, tbf,
    bwar,
    fwar,
    outs,
    -- Totals that the leaderboard metrics add up.
    er_lg, fip_weighted, fip_weight,
    outs_minimum, outs_minimum_over_mlb, negro_league_outs
    {{- column_names(fg_columns) }}
    {{- column_names(bref_columns) }}
    , positions.pos
    , awards.awards
    , gf
from grouped
left join {{ ref('pitching_season_minimums') }} as minimums
    using (fangraphs_id, season)
left join {{ ref('int_player_positions') }} as positions
    on positions.grain = 'season'
    and grouped.bbref_id = positions.bbref_id
    and grouped.season = positions.season
left join {{ ref('int_player_awards') }} as awards
    on grouped.bbref_id = awards.bbref_id
    and grouped.season = awards.season
