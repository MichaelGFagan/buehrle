-- FanGraphs regular season batting, one row per player, season, and team.
-- Team is the Baseball Reference team code, so this joins to B-R rows. Two
-- FanGraphs teams can share one B-R code in a season (such as ACG and TC in
-- the Negro Leagues). Those rows are added together and the rates recomputed.
{% set fg_columns = batting_fangraphs_columns() %}

with

batting as (

    select * from {{ ref('stg_fangraphs__batting') }}
    where leg = 'REG'
        and pa > 0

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
        batting.fangraphs_id,
        crosswalk.chadwick_person_key,
        crosswalk.bbref_id,
        coalesce(batting.mlbam_id, crosswalk.mlbam_id) as mlbam_id,
        crosswalk.retro_id,
        batting.player_name,
        batting.season,
        batting.age,
        coalesce(teams.teamIDBR, batting.team) as team,
        batting.g,
        batting.pa,
        batting.ab,
        batting.r,
        batting.h,
        batting.doubles,
        batting.triples,
        batting.hr,
        batting.rbi,
        batting.sb,
        batting.cs,
        batting.bb,
        batting.so,
        batting.gdp,
        batting.hbp,
        batting.sh,
        batting.sf,
        batting.ibb,
        batting.avg,
        batting.obp,
        batting.slg,
        batting.ops,
        batting.woba,
        batting.wrc_plus,
        batting.fwar
        {{- source_columns(fg_columns, batting_fangraphs_sources(), 'batting') }}
    from batting
    left join teams
        on batting.season = teams.season
        and batting.teamid = teams.teamid
    left join crosswalk
        on batting.fangraphs_id = crosswalk.fangraphs_id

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
        cast(sum(g) as bigint) as g,
        cast(sum(pa) as bigint) as pa,
        cast(sum(ab) as bigint) as ab,
        cast(sum(r) as bigint) as r,
        cast(sum(h) as bigint) as h,
        cast(sum(doubles) as bigint) as doubles,
        cast(sum(triples) as bigint) as triples,
        cast(sum(hr) as bigint) as hr,
        cast(sum(rbi) as bigint) as rbi,
        cast(sum(sb) as bigint) as sb,
        cast(sum(cs) as bigint) as cs,
        cast(sum(bb) as bigint) as bb,
        cast(sum(so) as bigint) as so,
        cast(sum(gdp) as bigint) as gdp,
        cast(sum(hbp) as bigint) as hbp,
        cast(sum(sh) as bigint) as sh,
        cast(sum(sf) as bigint) as sf,
        cast(sum(ibb) as bigint) as ibb,
        max(avg) as avg_single,
        max(obp) as obp_single,
        max(slg) as slg_single,
        max(ops) as ops_single,
        max(woba) as woba_single,
        max(wrc_plus) as wrc_plus_single,
        -- IBB, SF, and HBP were not recorded in some seasons. Count them as zero in formulas.
        sum(woba * (ab + bb - coalesce(ibb, 0) + coalesce(sf, 0) + coalesce(hbp, 0))) / nullif(sum(case when woba is not null then ab + bb - coalesce(ibb, 0) + coalesce(sf, 0) + coalesce(hbp, 0) end), 0) as woba_combined,
        sum(wrc_plus * pa) / nullif(sum(case when wrc_plus is not null then pa end), 0) as wrc_plus_combined,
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
    g,
    pa,
    ab,
    r,
    h,
    doubles,
    triples,
    hr,
    rbi,
    sb,
    cs,
    bb,
    so,
    h + doubles + 2 * triples + 3 * hr as tb,
    gdp,
    hbp,
    sh,
    sf,
    ibb,
    case when row_count = 1 then avg_single else h / nullif(ab, 0) end as avg,
    case when row_count = 1 then obp_single else (h + bb + coalesce(hbp, 0)) / nullif(ab + bb + coalesce(hbp, 0) + coalesce(sf, 0), 0) end as obp,
    case when row_count = 1 then slg_single
        else (h + doubles + 2 * triples + 3 * hr) / nullif(ab, 0) end as slg,
    case when row_count = 1 then ops_single
        else (h + bb + coalesce(hbp, 0)) / nullif(ab + bb + coalesce(hbp, 0) + coalesce(sf, 0), 0)
            + (h + doubles + 2 * triples + 3 * hr) / nullif(ab, 0) end as ops,
    case when row_count = 1 then woba_single else woba_combined end as woba,
    case when row_count = 1 then wrc_plus_single else wrc_plus_combined end as wrc_plus,
    fwar
    {{- column_names(fg_columns) }}
from grouped
