with

source as (

    select * from {{ source('statcast_pitching_leaderboards', 'pitch_arsenal_stats') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as mlbam_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,
        nullif(team_name_alt, '') as team_name_alt,
        nullif(pitch_type, '') as pitch_type,
        nullif(pitch_name, '') as pitch_name,

        ---------- numerics
        try_cast(nullif(run_value_per_100, '') as double) as run_value_per_100,
        try_cast(nullif(run_value, '') as bigint) as run_value,
        try_cast(nullif(pitches, '') as bigint) as pitches,
        try_cast(nullif(pitch_usage, '') as double) as pitch_usage,
        try_cast(nullif(pa, '') as bigint) as pa,
        try_cast(nullif(ba, '') as double) as ba,
        try_cast(nullif(slg, '') as double) as slg,
        try_cast(nullif(woba, '') as double) as woba,
        try_cast(nullif(whiff_percent, '') as double) as whiff_percent,
        try_cast(nullif(k_percent, '') as double) as k_percent,
        try_cast(nullif(put_away, '') as double) as put_away,
        try_cast(nullif(est_ba, '') as double) as est_ba,
        try_cast(nullif(est_slg, '') as double) as est_slg,
        try_cast(nullif(est_woba, '') as double) as est_woba,
        try_cast(nullif(hard_hit_percent, '') as double) as hard_hit_percent,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
