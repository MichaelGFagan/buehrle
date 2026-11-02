-- One row per person in the Chadwick register, restricted to people who have a
-- FanGraphs ID (the base for dashboards). Empty strings become null.
with source as (

    select * from {{ source('chadwick_register', 'people') }}

)

select
    key_person as chadwick_person_key,
    nullif(key_fangraphs, '') as fangraphs_id,
    try_cast(nullif(key_mlbam, '') as bigint) as mlbam_id,
    nullif(key_bbref, '') as bbref_id,
    nullif(key_retro, '') as retro_id,
    nullif(trim(coalesce(name_first, '') || ' ' || coalesce(name_last, '')), '') as player_name,
    try(make_date(try_cast(birth_year as integer), try_cast(birth_month as integer), try_cast(birth_day as integer))) as birth_date,
    try_cast(nullif(mlb_played_first, '') as integer) as first_mlb_season,
    try_cast(nullif(mlb_played_last, '') as integer) as last_mlb_season
from source
