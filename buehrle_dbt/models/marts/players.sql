-- One row per player who has a FanGraphs batting or pitching line. The
-- FanGraphs ID is the key; the other IDs come from the Chadwick crosswalk.
select
    players.fangraphs_id,
    crosswalk.chadwick_person_key,
    coalesce(players.mlbam_id, crosswalk.mlbam_id) as mlbam_id,
    crosswalk.bbref_id,
    crosswalk.retro_id,
    coalesce(players.player_name, crosswalk.player_name) as player_name,
    players.bats,
    players.throws,
    crosswalk.birth_date,
    crosswalk.first_mlb_season,
    crosswalk.last_mlb_season
from {{ ref('int_fangraphs__players') }} as players
left join {{ ref('int_player_crosswalk') }} as crosswalk
    on players.fangraphs_id = crosswalk.fangraphs_id
