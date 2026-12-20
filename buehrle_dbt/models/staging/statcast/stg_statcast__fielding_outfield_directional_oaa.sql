with

source as (

    select * from {{ source('statcast_fielding_leaderboards', 'outfield_directional_oaa') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as mlbam_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,

        ---------- numerics
        try_cast(nullif(attempts, '') as bigint) as attempts,
        try_cast(nullif(n_outs_above_average, '') as bigint) as n_outs_above_average,
        try_cast(nullif(n_oaa_slice_back_left, '') as bigint) as n_oaa_slice_back_left,
        try_cast(nullif(n_oaa_slice_back, '') as bigint) as n_oaa_slice_back,
        try_cast(nullif(n_oaa_slice_back_right, '') as bigint) as n_oaa_slice_back_right,
        try_cast(nullif(n_oaa_slice_back_all, '') as bigint) as n_oaa_slice_back_all,
        try_cast(nullif(n_oaa_slice_in_left, '') as bigint) as n_oaa_slice_in_left,
        try_cast(nullif(n_oaa_slice_in, '') as bigint) as n_oaa_slice_in,
        try_cast(nullif(n_oaa_slice_in_right, '') as bigint) as n_oaa_slice_in_right,
        try_cast(nullif(n_oaa_slice_in_all, '') as bigint) as n_oaa_slice_in_all,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
