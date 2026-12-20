{{ config(severity='warn') }}

-- Warns when more than 302 FanGraphs Negro League players (1920 to 1948, no
-- MLBAM ID, batting or pitching) have no match in the crosswalk.
with

players as (

    select fangraphs_id
    from {{ ref('stg_fangraphs__batting') }}
    where mlbam_id is null
        and season between 1920 and 1948
        and leg = 'REG'

    union

    select fangraphs_id
    from {{ ref('stg_fangraphs__pitching') }}
    where mlbam_id is null
        and season between 1920 and 1948
        and leg = 'REG'

),

unmatched as (

    select players.fangraphs_id
    from players
    left join {{ ref('int_player_crosswalk__negro_leagues') }} as matches
        on players.fangraphs_id = matches.fangraphs_id
    where matches.fangraphs_id is null

)

select count(*) as unmatched_players
from unmatched
having count(*) > 302
