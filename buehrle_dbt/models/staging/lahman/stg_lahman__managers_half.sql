with

source as (

    select * from {{ source('lahman', 'managers_half') }}

),

renamed as (

    select

        ---------- ids
        nullif(playerid, '') as lahman_id,

        ---------- strings
        nullif(teamid, '') as team,
        nullif(lgid, '') as league,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season,
        try_cast(nullif(inseason, '') as bigint) as inseason,
        try_cast(nullif(half, '') as bigint) as half,
        try_cast(nullif(g, '') as bigint) as g,
        try_cast(nullif(w, '') as bigint) as w,
        try_cast(nullif(l, '') as bigint) as l,
        try_cast(nullif(rank, '') as bigint) as rank

    from source

)

select * from renamed
