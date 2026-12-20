-- Spot checks against Baseball Reference and FanGraphs. Returns one row for each
-- check that fails.
with

trout_2012 as (

    select pa, bwar
    from {{ ref('batting_seasons') }}
    where fangraphs_id = '10155' and season = 2012

),

soto_2022 as (

    select team, team_count, pa, ab, h, hr, bb
    from {{ ref('batting_seasons') }}
    where fangraphs_id = '20123' and season = 2022

),

soto_2022_teams as (

    select team, pa
    from {{ ref('batting_team_seasons') }}
    where fangraphs_id = '20123' and season = 2022

),

trout_career as (

    select pa, ops_plus
    from {{ ref('batting_careers') }}
    where fangraphs_id = '10155'

)

select 'trout 2012 pa and bwar' as failed_check
where not exists (select 1 from trout_2012 where pa = 639 and round(bwar, 1) = 10.5)

union all

-- Soto 2022 totals: 664 PA, 524 AB, 127 H, 27 HR, 135 BB across WSN and SDP.
select 'soto 2022 season total'
where not exists (
    select 1 from soto_2022
    where team = '2TM' and team_count = 2
        and pa = 664 and ab = 524 and h = 127 and hr = 27 and bb = 135
)

union all

select 'soto 2022 team rows'
where (select count(*) from soto_2022_teams where team in ('WSN', 'SDP')) != 2
    or (select sum(pa) from soto_2022_teams) != 664

union all

select 'trout career pa and ops_plus'
where not exists (select 1 from trout_career where pa >= 7837 and round(ops_plus) = 166)
