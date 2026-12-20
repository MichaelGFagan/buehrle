with

source as (

    select * from {{ source('lahman', 'batting') }}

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
        try_cast(nullif(stint, '') as bigint) as stint,
        try_cast(nullif(g, '') as bigint) as g,
        try_cast(nullif(ab, '') as bigint) as ab,
        try_cast(nullif(r, '') as bigint) as r,
        try_cast(nullif(h, '') as bigint) as h,
        try_cast(nullif(_2b, '') as bigint) as doubles,
        try_cast(nullif(_3b, '') as bigint) as triples,
        try_cast(nullif(hr, '') as bigint) as hr,
        try_cast(nullif(rbi, '') as bigint) as rbi,
        try_cast(nullif(sb, '') as bigint) as sb,
        try_cast(nullif(cs, '') as bigint) as cs,
        try_cast(nullif(bb, '') as bigint) as bb,
        try_cast(nullif(so, '') as bigint) as so,
        try_cast(nullif(ibb, '') as bigint) as ibb,
        try_cast(nullif(hbp, '') as bigint) as hbp,
        try_cast(nullif(sh, '') as bigint) as sh,
        try_cast(nullif(sf, '') as bigint) as sf,
        try_cast(nullif(gidp, '') as bigint) as gdp

    from source

)

select * from renamed
