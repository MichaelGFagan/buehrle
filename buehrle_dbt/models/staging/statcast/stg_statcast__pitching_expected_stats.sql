with

source as (

    select * from {{ source('statcast_pitching_leaderboards', 'expected_stats') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as mlbam_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,

        ---------- numerics
        try_cast(nullif(year, '') as bigint) as season,
        try_cast(nullif(pa, '') as bigint) as pa,
        try_cast(nullif(bip, '') as bigint) as bip,
        try_cast(nullif(ba, '') as double) as ba,
        try_cast(nullif(est_ba, '') as double) as xba,
        try_cast(nullif(est_ba_minus_ba_diff, '') as double) as xba_diff,
        try_cast(nullif(slg, '') as double) as slg,
        try_cast(nullif(est_slg, '') as double) as xslg,
        try_cast(nullif(est_slg_minus_slg_diff, '') as double) as est_slg_minus_slg_diff,
        try_cast(nullif(woba, '') as double) as woba,
        try_cast(nullif(est_woba, '') as double) as xwoba,
        try_cast(nullif(est_woba_minus_woba_diff, '') as double) as est_woba_minus_woba_diff,
        try_cast(nullif(era, '') as double) as era,
        try_cast(nullif(xera, '') as double) as xera,
        try_cast(nullif(era_minus_xera_diff, '') as double) as xera_diff

    from source

)

select * from renamed
