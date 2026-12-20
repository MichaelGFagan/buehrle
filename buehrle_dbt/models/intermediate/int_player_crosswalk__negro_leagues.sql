-- Matches FanGraphs Negro League players (no MLBAM ID) to Baseball Reference
-- players. Batting and pitching rows from both sources count. A candidate pair is a FanGraphs player and a B-R player with a row for
-- the same season and team. Tier 1 is an exact full-name match. Tier 2 is a
-- last-name match for players with no tier 1 candidate. Only unique pairs match.
with

fangraphs_rows as (

    select distinct
        fg.fangraphs_id,
        fg.season,
        coalesce(teams.teamIDBR, fg.team) as team,
        fg.player_name
    from (
        select fangraphs_id, season, teamid, team, player_name, mlbam_id, leg
        from {{ ref('stg_fangraphs__batting') }}
        union all
        select fangraphs_id, season, teamid, team, player_name, mlbam_id, leg
        from {{ ref('stg_fangraphs__pitching') }}
    ) as fg
    left join {{ ref('team_ids') }} as teams
        on fg.season = teams.yearID
        and fg.teamid = teams.teamIDfg
    where fg.mlbam_id is null
        and fg.season between 1920 and 1948
        and fg.leg = 'REG'

),

bref_rows as (

    select distinct
        bbref_id,
        season,
        team,
        player_name,
        mlbam_id
    from (
        select bbref_id, season, team, player_name, mlbam_id, league
        from {{ ref('stg_baseball_reference__batting_war') }}
        union all
        select bbref_id, season, team, player_name, mlbam_id, league
        from {{ ref('stg_baseball_reference__pitching_war') }}
    ) as war
    where league in ('NNL', 'ECL', 'ANL', 'EWL', 'NSL', 'NN2', 'NAL')
        and bbref_id is not null

),

fangraphs_names as (

    select
        fangraphs_id,
        season,
        team,
        lower(strip_accents(trim(player_name))) as full_name,
        regexp_extract(
            trim(regexp_replace(lower(strip_accents(player_name)), '[.,]|\s+(jr|sr|ii|iii|iv)\s*$', '', 'g')),
            '([^ ]+)$', 1
        ) as last_name
    from fangraphs_rows

),

bref_names as (

    select
        bbref_id,
        season,
        team,
        lower(strip_accents(trim(player_name))) as full_name,
        regexp_extract(
            trim(regexp_replace(lower(strip_accents(player_name)), '[.,]|\s+(jr|sr|ii|iii|iv)\s*$', '', 'g')),
            '([^ ]+)$', 1
        ) as last_name
    from bref_rows

),

pairs as (

    select distinct
        fg.fangraphs_id,
        bref.bbref_id,
        fg.full_name = bref.full_name as is_same_full_name,
        fg.last_name = bref.last_name as is_same_last_name
    from fangraphs_names as fg
    inner join bref_names as bref
        on fg.season = bref.season
        and fg.team = bref.team

),

tier_1_candidates as (

    select
        fangraphs_id,
        bbref_id,
        count(*) over (partition by fangraphs_id) as fangraphs_pair_count,
        count(*) over (partition by bbref_id) as bref_pair_count
    from pairs
    where is_same_full_name

),

tier_1 as (

    select fangraphs_id, bbref_id
    from tier_1_candidates
    where fangraphs_pair_count = 1
        and bref_pair_count = 1

),

tier_2_candidates as (

    select
        pairs.fangraphs_id,
        pairs.bbref_id,
        count(*) over (partition by pairs.fangraphs_id) as fangraphs_pair_count,
        count(*) over (partition by pairs.bbref_id) as bref_pair_count
    from pairs
    where not pairs.is_same_full_name
        and pairs.is_same_last_name
        and pairs.fangraphs_id not in (select fangraphs_id from tier_1_candidates)
        and pairs.bbref_id not in (select bbref_id from tier_1)

),

tier_2 as (

    select fangraphs_id, bbref_id
    from tier_2_candidates
    where fangraphs_pair_count = 1
        and bref_pair_count = 1

),

matches as (

    select fangraphs_id, bbref_id, 1 as match_tier from tier_1
    union all
    select fangraphs_id, bbref_id, 2 as match_tier from tier_2

),

bref_mlbam as (

    select bbref_id, max(mlbam_id) as mlbam_id
    from bref_rows
    group by bbref_id

)

select
    matches.fangraphs_id,
    matches.bbref_id,
    bref_mlbam.mlbam_id,
    matches.match_tier
from matches
left join bref_mlbam
    on matches.bbref_id = bref_mlbam.bbref_id
