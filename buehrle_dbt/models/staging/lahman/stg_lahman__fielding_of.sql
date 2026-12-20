with

source as (

    select * from {{ source('lahman', 'fielding_of') }}

),

renamed as (

    select

        ---------- ids
        nullif(playerid, '') as lahman_id,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season,
        try_cast(nullif(stint, '') as bigint) as stint,
        try_cast(nullif(glf, '') as bigint) as glf,
        try_cast(nullif(gcf, '') as bigint) as gcf,
        try_cast(nullif(grf, '') as bigint) as grf

    from source

)

select * from renamed
