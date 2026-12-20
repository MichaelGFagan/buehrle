with

source as (

    select * from {{ source('lahman', 'fielding_post') }}

),

renamed as (

    select

        ---------- ids
        nullif(playerid, '') as lahman_id,

        ---------- strings
        nullif(teamid, '') as team,
        nullif(lgid, '') as league,
        nullif(round, '') as round,
        nullif(pos, '') as pos,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season,
        try_cast(nullif(g, '') as bigint) as g,
        try_cast(nullif(gs, '') as bigint) as gs,
        try_cast(nullif(innouts, '') as bigint) as innouts,
        try_cast(nullif(po, '') as bigint) as po,
        try_cast(nullif(a, '') as bigint) as a,
        try_cast(nullif(e, '') as bigint) as e,
        try_cast(nullif(dp, '') as bigint) as dp,
        try_cast(nullif(tp, '') as bigint) as tp,
        try_cast(nullif(pb, '') as bigint) as pb,
        try_cast(nullif(sb, '') as bigint) as sb,
        try_cast(nullif(cs, '') as bigint) as cs

    from source

)

select * from renamed
