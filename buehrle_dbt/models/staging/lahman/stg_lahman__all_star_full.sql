with

source as (

    select * from {{ source('lahman', 'all_star_full') }}

),

renamed as (

    select

        ---------- ids
        nullif(playerid, '') as lahman_id,

        ---------- strings
        nullif(gameid, '') as gameid,
        nullif(teamid, '') as team,
        nullif(lgid, '') as league,
        nullif(startingpos, '') as startingpos,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season,
        try_cast(nullif(gamenum, '') as bigint) as gamenum,
        try_cast(nullif(gp, '') as bigint) as gp

    from source

)

select * from renamed
