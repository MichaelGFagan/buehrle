with

source as (

    select * from {{ source('lahman', 'award_shares_managers') }}

),

renamed as (

    select

        ---------- ids
        nullif(playerid, '') as lahman_id,

        ---------- strings
        nullif(awardid, '') as awardid,
        nullif(lgid, '') as league,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season,
        try_cast(nullif(pointswon, '') as bigint) as pointswon,
        try_cast(nullif(pointsmax, '') as bigint) as pointsmax,
        try_cast(nullif(votesfirst, '') as bigint) as votesfirst

    from source

)

select * from renamed
