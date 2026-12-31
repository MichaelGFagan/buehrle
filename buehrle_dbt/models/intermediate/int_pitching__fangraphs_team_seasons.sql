-- FanGraphs regular season pitching, one row per player, season, and team.
-- Team is the Baseball Reference team code, so this joins to B-R rows. Two
-- FanGraphs teams can share one B-R code in a season. Those rows are added
-- together and the rates recomputed. outs is ip converted to outs, so marts can
-- add innings exactly.
{% set fg_columns = pitching_fangraphs_columns() %}

with

pitching as (

    select
        *,
        floor(ip) * 3 + round((ip - floor(ip)) * 10) as outs
    from {{ ref('stg_fangraphs__pitching') }}
    where leg = 'REG'
        and (ip > 0 or tbf > 0)

),

teams as (

    select yearID as season, teamIDfg as teamid, teamIDBR
    from {{ ref('team_ids') }}

),

crosswalk as (

    select chadwick_person_key, fangraphs_id, bbref_id, mlbam_id, retro_id
    from {{ ref('int_player_crosswalk') }}

),

mapped as (

    select
        pitching.fangraphs_id,
        crosswalk.chadwick_person_key,
        crosswalk.bbref_id,
        coalesce(pitching.mlbam_id, crosswalk.mlbam_id) as mlbam_id,
        crosswalk.retro_id,
        pitching.player_name,
        pitching.season,
        pitching.age,
        coalesce(teams.teamIDBR, pitching.team) as team,
        pitching.w,
        pitching.l,
        pitching.g,
        pitching.gs,
        pitching.cg,
        pitching.sho,
        pitching.sv,
        pitching.outs,
        pitching.h,
        pitching.r,
        pitching.er,
        pitching.hr,
        pitching.bb,
        pitching.ibb,
        pitching.so,
        pitching.hbp,
        pitching.bk,
        pitching.wp,
        pitching.tbf,
        pitching.era,
        pitching.whip,
        pitching.k_bb,
        pitching.fip,
        pitching.fwar
        {{- source_columns(fg_columns, pitching_fangraphs_sources(), 'pitching') }}
    from pitching
    left join teams
        on pitching.season = teams.season
        and pitching.teamid = teams.teamid
    left join crosswalk
        on pitching.fangraphs_id = crosswalk.fangraphs_id

),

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
        team,
        count(*) as row_count,
        max(era) as era_single,
        max(whip) as whip_single,
        max(k_bb) as k_bb_single,
        max(fip) as fip_single,
        cast(sum(w) as bigint) as w,
        cast(sum(l) as bigint) as l,
        cast(sum(g) as bigint) as g,
        cast(sum(gs) as bigint) as gs,
        cast(sum(cg) as bigint) as cg,
        cast(sum(sho) as bigint) as sho,
        cast(sum(sv) as bigint) as sv,
        cast(sum(outs) as bigint) as outs,
        cast(sum(h) as bigint) as h,
        cast(sum(r) as bigint) as r,
        cast(sum(er) as bigint) as er,
        cast(sum(hr) as bigint) as hr,
        cast(sum(bb) as bigint) as bb,
        cast(sum(ibb) as bigint) as ibb,
        cast(sum(so) as bigint) as so,
        cast(sum(hbp) as bigint) as hbp,
        cast(sum(bk) as bigint) as bk,
        cast(sum(wp) as bigint) as wp,
        cast(sum(tbf) as bigint) as tbf,
        sum(fip * outs / 3.0) / nullif(sum(case when fip is not null then outs / 3.0 end), 0) as fip_combined,
        sum(fwar) as fwar
        {{- total_columns(fg_columns, keep_single=true) }}
    from mapped
    group by fangraphs_id, season, team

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
    team,
    w,
    l,
    g,
    gs,
    cg,
    sho,
    sv,
    outs,
    floor(outs / 3) + (outs % 3) / 10.0 as ip,
    h,
    r,
    er,
    hr,
    bb,
    ibb,
    so,
    hbp,
    bk,
    wp,
    tbf,
    w / nullif(w + l, 0) as win_pct,
    case when row_count = 1 then era_single else 9 * er / nullif(outs / 3.0, 0) end as era,
    case when row_count = 1 then fip_single else fip_combined end as fip,
    case when row_count = 1 then whip_single else (bb + h) / nullif(outs / 3.0, 0) end as whip,
    9 * h / nullif(outs / 3.0, 0) as h_9,
    9 * hr / nullif(outs / 3.0, 0) as hr_9,
    9 * bb / nullif(outs / 3.0, 0) as bb_9,
    9 * so / nullif(outs / 3.0, 0) as k_9,
    case when row_count = 1 then k_bb_single else so / nullif(bb, 0) end as k_bb,
    fwar
    {{- column_names(fg_columns) }}
from grouped
