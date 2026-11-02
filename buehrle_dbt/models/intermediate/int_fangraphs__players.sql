-- One row per FanGraphs player seen in the batting or pitching lines, with the
-- name, MLBAM ID, and handedness from their most recent season.
with batters as (

    select fangraphs_id, season, player_name, mlbam_id, bats, cast(null as varchar) as throws
    from {{ ref('stg_fangraphs__batting') }}

),

pitchers as (

    select fangraphs_id, season, player_name, mlbam_id, cast(null as varchar) as bats, throws
    from {{ ref('stg_fangraphs__pitching') }}

),

combined as (

    select * from batters
    union all
    select * from pitchers

)

select
    fangraphs_id,
    arg_max(player_name, season) as player_name,
    arg_max(mlbam_id, season) filter (where mlbam_id is not null) as mlbam_id,
    arg_max(bats, season) filter (where bats is not null) as bats,
    arg_max(throws, season) filter (where throws is not null) as throws
from combined
group by fangraphs_id
