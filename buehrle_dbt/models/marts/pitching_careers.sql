-- Baseball Reference "Standard Pitching" career totals, one row per player.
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
        min(season) as first_season,
        max(season) as last_season,
        count(distinct season) as season_count,
        {{ pitching_sums() }}
        , cast(sum(gf) as bigint) as gf
        {{- total_columns(fg_columns) }}
        {{- total_columns(bref_columns) }}
    from {{ ref('pitching_team_seasons') }}
    group by fangraphs_id

)

select
    fangraphs_id,
    chadwick_person_key,
    grouped.bbref_id,
    mlbam_id,
    retro_id,
    player_name,
    first_season,
    last_season,
    season_count,
    w, l, g, gs, cg, sho, sv,
    {{ pitching_rates() }},
    h, r, er, hr, bb, ibb, so, hbp, bk, wp, tbf,
    bwar,
    fwar,
    outs
    {{- column_names(fg_columns) }}
    {{- column_names(bref_columns) }}
    , positions.pos
    , gf
from grouped
left join {{ ref('int_player_positions') }} as positions
    on positions.grain = 'career'
    and grouped.bbref_id = positions.bbref_id
