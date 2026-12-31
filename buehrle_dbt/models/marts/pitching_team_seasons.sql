-- Baseball Reference "Standard Pitching" rows, one per player, season, and team.
-- FanGraphs is the base for counting stats. B-R adds bWAR, ERA+, and league.
-- er_lg and outs are kept so the season and career marts can recompute ERA+ and
-- add innings exactly.
{% set fg_columns = pitching_fangraphs_columns() %}
{% set bref_columns = pitching_bref_columns() %}

select
    fg.fangraphs_id,
    fg.chadwick_person_key,
    fg.bbref_id,
    fg.mlbam_id,
    fg.retro_id,
    fg.player_name,
    fg.season,
    fg.age,
    fg.team,
    bref.league,
    fg.w,
    fg.l,
    fg.g,
    fg.gs,
    fg.cg,
    fg.sho,
    fg.sv,
    fg.ip,
    fg.h,
    fg.r,
    fg.er,
    fg.hr,
    fg.bb,
    fg.ibb,
    fg.so,
    fg.hbp,
    fg.bk,
    fg.wp,
    fg.tbf,
    fg.win_pct,
    fg.era,
    100 * bref.er_lg / nullif(fg.er, 0) as era_plus,
    fg.fip,
    fg.whip,
    fg.h_9,
    fg.hr_9,
    fg.bb_9,
    fg.k_9,
    fg.k_bb,
    bref.bwar,
    fg.fwar,
    bref.er_lg,
    fg.outs
    {{- column_names(fg_columns, 'fg.') }}
    {{- column_names(bref_columns, 'bref.') }}
    , positions.pos
    , awards.awards
    , lahman.gf
from {{ ref('int_pitching__fangraphs_team_seasons') }} as fg
left join {{ ref('int_pitching__bref_team_seasons') }} as bref
    on fg.bbref_id = bref.bbref_id
    and fg.season = bref.season
    and fg.team = bref.team
left join {{ ref('int_player_positions') }} as positions
    on positions.grain = 'team_season'
    and fg.bbref_id = positions.bbref_id
    and fg.season = positions.season
    and fg.team = positions.team
left join {{ ref('int_player_awards') }} as awards
    on fg.bbref_id = awards.bbref_id
    and fg.season = awards.season
left join {{ ref('int_pitching__lahman_team_seasons') }} as lahman
    on fg.bbref_id = lahman.bbref_id
    and fg.season = lahman.season
    and fg.team = lahman.team
