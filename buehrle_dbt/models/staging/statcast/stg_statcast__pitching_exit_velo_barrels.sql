with

source as (

    select * from {{ source('statcast_pitching_leaderboards', 'exit_velo_barrels') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as mlbam_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,

        ---------- numerics
        try_cast(nullif(attempts, '') as bigint) as bbe,
        try_cast(nullif(avg_hit_angle, '') as double) as la,
        try_cast(nullif(anglesweetspotpercent, '') as double) / 100 as sweet_spot_pct,
        try_cast(nullif(max_hit_speed, '') as double) as max_ev,
        try_cast(nullif(avg_hit_speed, '') as double) as ev,
        try_cast(nullif(ev50, '') as double) as ev50,
        try_cast(nullif(fbld, '') as double) as ev_fbld,
        try_cast(nullif(gb, '') as double) as ev_gb,
        try_cast(nullif(max_distance, '') as double) as max_distance,
        try_cast(nullif(avg_distance, '') as bigint) as avg_distance,
        try_cast(nullif(avg_hr_distance, '') as double) as avg_hr_distance,
        try_cast(nullif(ev95plus, '') as bigint) as hard_hit,
        try_cast(nullif(ev95percent, '') as double) / 100 as hard_hit_pct,
        try_cast(nullif(barrels, '') as bigint) as barrels,
        try_cast(nullif(brl_percent, '') as double) / 100 as barrel_pct,
        try_cast(nullif(brl_pa, '') as double) / 100 as barrel_pa_pct,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
