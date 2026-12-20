-- Spot checks against Baseball Reference and FanGraphs. Returns one row for each
-- check that fails.
with

buehrle_2001 as (

    select ip, era_plus
    from {{ ref('pitching_seasons') }}
    where bbref_id = 'buehrma01' and season = 2001

),

buehrle_career as (

    select ip, era_plus, w, l
    from {{ ref('pitching_careers') }}
    where bbref_id = 'buehrma01'

),

hill_2021 as (

    select team, team_count, ip, outs, er
    from {{ ref('pitching_seasons') }}
    where fangraphs_id = '4806' and season = 2021

),

hill_2021_teams as (

    select outs
    from {{ ref('pitching_team_seasons') }}
    where fangraphs_id = '4806' and season = 2021

)

select 'buehrle 2001 ip and era_plus' as failed_check
where not exists (select 1 from buehrle_2001 where ip = 221.1 and round(era_plus) = 140)

union all

select 'buehrle career ip, era_plus, and record'
where not exists (
    select 1 from buehrle_career
    where ip = 3283.1 and round(era_plus) = 117 and w = 214 and l = 160
)

union all

-- Rich Hill 2021 (two teams): 158.2 IP is 476 outs. The team rows must add up
-- to the total, so .1 and .2 innings are not added as decimals.
select 'hill 2021 season total'
where not exists (
    select 1 from hill_2021
    where team = '2TM' and team_count = 2 and ip = 158.2 and outs = 476
)
    or (select sum(outs) from hill_2021_teams) != 476
