-- Player ID crosswalk via Chadwick: one row per person, keyed by Chadwick's
-- person key, for people who have a FanGraphs ID. FanGraphs is the base for the
-- marts, so people without one are left out.
select
    chadwick_person_key,
    fangraphs_id,
    mlbam_id,
    bbref_id,
    retro_id,
    player_name,
    birth_date,
    first_mlb_season,
    last_mlb_season
from {{ ref('stg_chadwick__people') }}
where fangraphs_id is not null
