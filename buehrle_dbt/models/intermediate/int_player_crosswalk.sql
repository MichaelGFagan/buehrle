-- Player ID crosswalk: one row per player with a FanGraphs ID. Chadwick comes
-- first. The Negro League crosswalk fills in only when Chadwick has no FanGraphs
-- ID for the B-R player.
with

chadwick as (

    select
        chadwick_person_key,
        fangraphs_id,
        bbref_id,
        mlbam_id,
        retro_id
    from {{ ref('stg_chadwick__people') }}
    where fangraphs_id is not null

),

negro_leagues as (

    select
        cast(null as varchar) as chadwick_person_key,
        fangraphs_id,
        bbref_id,
        mlbam_id,
        cast(null as varchar) as retro_id
    from {{ ref('int_player_crosswalk__negro_leagues') }}
    where bbref_id not in (select bbref_id from chadwick where bbref_id is not null)
        and fangraphs_id not in (select fangraphs_id from chadwick)

)

select * from chadwick
union all
select * from negro_leagues
