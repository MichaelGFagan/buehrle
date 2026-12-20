with

source as (

    select * from {{ source('statcast_pitching_leaderboards', 'bat_tracking') }}

),

renamed as (

    select

        ---------- ids
        nullif(id, '') as mlbam_id,

        ---------- strings
        nullif(name, '') as player_name,

        ---------- numerics
        try_cast(nullif(swings_competitive, '') as bigint) as swings_competitive,
        try_cast(nullif(percent_swings_competitive, '') as double) as percent_swings_competitive,
        try_cast(nullif(contact, '') as bigint) as contact,
        try_cast(nullif(avg_bat_speed, '') as double) as avg_bat_speed,
        try_cast(nullif(hard_swing_rate, '') as double) as hard_swing_rate,
        try_cast(nullif(squared_up_per_bat_contact, '') as double) as squared_up_per_bat_contact,
        try_cast(nullif(squared_up_per_swing, '') as double) as squared_up_per_swing,
        try_cast(nullif(blast_per_bat_contact, '') as double) as blast_per_bat_contact,
        try_cast(nullif(blast_per_swing, '') as double) as blast_per_swing,
        try_cast(nullif(swing_length, '') as double) as swing_length,
        try_cast(nullif(swords, '') as bigint) as swords,
        try_cast(nullif(batter_run_value, '') as double) as batter_run_value,
        try_cast(nullif(whiffs, '') as bigint) as whiffs,
        try_cast(nullif(whiff_per_swing, '') as double) as whiff_per_swing,
        try_cast(nullif(batted_ball_events, '') as bigint) as batted_ball_events,
        try_cast(nullif(batted_ball_event_per_swing, '') as double) as batted_ball_event_per_swing,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
