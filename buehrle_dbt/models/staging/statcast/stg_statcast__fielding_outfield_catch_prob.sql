with

source as (

    select * from {{ source('statcast_fielding_leaderboards', 'outfield_catch_prob') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as mlbam_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,

        ---------- numerics
        try_cast(nullif(oaa, '') as double) as oaa,
        try_cast(nullif(n_fieldout_5stars, '') as bigint) as n_fieldout_5stars,
        try_cast(nullif(n_opp_5stars, '') as bigint) as n_opp_5stars,
        try_cast(nullif(n_5star_percent, '') as double) as n_5star_percent,
        try_cast(nullif(n_fieldout_4stars, '') as bigint) as n_fieldout_4stars,
        try_cast(nullif(n_opp_4stars, '') as bigint) as n_opp_4stars,
        try_cast(nullif(n_4star_percent, '') as double) as n_4star_percent,
        try_cast(nullif(n_fieldout_3stars, '') as bigint) as n_fieldout_3stars,
        try_cast(nullif(n_opp_3stars, '') as bigint) as n_opp_3stars,
        try_cast(nullif(n_3star_percent, '') as double) as n_3star_percent,
        try_cast(nullif(n_fieldout_2stars, '') as bigint) as n_fieldout_2stars,
        try_cast(nullif(n_opp_2stars, '') as bigint) as n_opp_2stars,
        try_cast(nullif(n_2star_percent, '') as double) as n_2star_percent,
        try_cast(nullif(n_fieldout_1stars, '') as bigint) as n_fieldout_1stars,
        try_cast(nullif(n_opp_1stars, '') as bigint) as n_opp_1stars,
        try_cast(nullif(n_1star_percent, '') as double) as n_1star_percent,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
