with

source as (

    select * from {{ source('statcast_running_leaderboards', 'running_splits') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as mlbam_id,
        nullif(team_id, '') as team_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,
        nullif(name_abbrev, '') as player_name_abbrev,
        nullif(position_name, '') as position_name,
        nullif(bat_side, '') as bats,
        nullif(split_type, '') as split_type,

        ---------- numerics
        try_cast(nullif(age, '') as bigint) as age,
        try_cast(nullif(seconds_since_hit_000, '') as double) as seconds_since_hit_000,
        try_cast(nullif(seconds_since_hit_005, '') as double) as seconds_since_hit_005,
        try_cast(nullif(seconds_since_hit_010, '') as double) as seconds_since_hit_010,
        try_cast(nullif(seconds_since_hit_015, '') as double) as seconds_since_hit_015,
        try_cast(nullif(seconds_since_hit_020, '') as double) as seconds_since_hit_020,
        try_cast(nullif(seconds_since_hit_025, '') as double) as seconds_since_hit_025,
        try_cast(nullif(seconds_since_hit_030, '') as double) as seconds_since_hit_030,
        try_cast(nullif(seconds_since_hit_035, '') as double) as seconds_since_hit_035,
        try_cast(nullif(seconds_since_hit_040, '') as double) as seconds_since_hit_040,
        try_cast(nullif(seconds_since_hit_045, '') as double) as seconds_since_hit_045,
        try_cast(nullif(seconds_since_hit_050, '') as double) as seconds_since_hit_050,
        try_cast(nullif(seconds_since_hit_055, '') as double) as seconds_since_hit_055,
        try_cast(nullif(seconds_since_hit_060, '') as double) as seconds_since_hit_060,
        try_cast(nullif(seconds_since_hit_065, '') as double) as seconds_since_hit_065,
        try_cast(nullif(seconds_since_hit_070, '') as double) as seconds_since_hit_070,
        try_cast(nullif(seconds_since_hit_075, '') as double) as seconds_since_hit_075,
        try_cast(nullif(seconds_since_hit_080, '') as double) as seconds_since_hit_080,
        try_cast(nullif(seconds_since_hit_085, '') as double) as seconds_since_hit_085,
        try_cast(nullif(seconds_since_hit_090, '') as double) as seconds_since_hit_090,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
