with

source as (

    select * from {{ source('statcast_batting_leaderboards', 'percentile_ranks') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as mlbam_id,

        ---------- strings
        nullif(player_name, '') as player_name,

        ---------- numerics
        try_cast(nullif(year, '') as bigint) as season,
        try_cast(nullif(xwoba, '') as double) as xwoba,
        try_cast(nullif(xba, '') as double) as xba,
        try_cast(nullif(xslg, '') as double) as xslg,
        try_cast(nullif(xiso, '') as bigint) as xiso,
        try_cast(nullif(xobp, '') as bigint) as xobp,
        try_cast(nullif(brl, '') as bigint) as brl,
        try_cast(nullif(brl_percent, '') as bigint) as brl_percent,
        try_cast(nullif(exit_velocity, '') as bigint) as exit_velocity,
        try_cast(nullif(max_ev, '') as double) as max_ev,
        try_cast(nullif(hard_hit_percent, '') as bigint) as hard_hit_percent,
        try_cast(nullif(k_percent, '') as bigint) as k_percent,
        try_cast(nullif(bb_percent, '') as bigint) as bb_percent,
        try_cast(nullif(whiff_percent, '') as bigint) as whiff_percent,
        try_cast(nullif(chase_percent, '') as bigint) as chase_percent,
        try_cast(nullif(arm_strength, '') as bigint) as arm_strength,
        try_cast(nullif(sprint_speed, '') as double) as sprint_speed,
        try_cast(nullif(oaa, '') as double) as oaa,
        try_cast(nullif(bat_speed, '') as bigint) as bat_speed,
        try_cast(nullif(squared_up_rate, '') as bigint) as squared_up_rate,
        try_cast(nullif(swing_length, '') as double) as swing_length

    from source

)

select * from renamed
