-- Baseball Reference "Standard Batting" rows, one per player, season, and team.
-- FanGraphs is the base for counting stats. B-R adds bWAR, OPS+, and league.
-- tob_lg and tb_lg are kept so the season and career marts can recompute OPS+.
{% set fg_columns = batting_fangraphs_columns() %}
{% set bref_columns = batting_bref_columns() %}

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
    fg.g,
    fg.pa,
    fg.ab,
    fg.r,
    fg.h,
    fg.doubles,
    fg.triples,
    fg.hr,
    fg.rbi,
    fg.sb,
    fg.cs,
    fg.bb,
    fg.so,
    fg.tb,
    fg.gdp,
    fg.hbp,
    fg.sh,
    fg.sf,
    fg.ibb,
    fg.avg,
    fg.obp,
    fg.slg,
    fg.ops,
    100 * ((fg.h + fg.bb + coalesce(fg.hbp, 0)) / bref.tob_lg + fg.tb / bref.tb_lg - 1) as ops_plus,
    fg.woba,
    fg.wrc_plus,
    bref.bwar,
    fg.fwar,
    bref.tob_lg,
    bref.tb_lg
    {{- column_names(fg_columns, 'fg.') }}
    {{- column_names(bref_columns, 'bref.') }}
    , positions.pos
    , awards.awards
from {{ ref('int_batting__fangraphs_team_seasons') }} as fg
left join {{ ref('int_batting__bref_team_seasons') }} as bref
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
