with

source as (

    select * from {{ source('lahman', 'pitching') }}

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
        try_cast(nullif(w, '') as bigint) as w,
        try_cast(nullif(l, '') as bigint) as l,
        try_cast(nullif(g, '') as bigint) as g,
        try_cast(nullif(gs, '') as bigint) as gs,
        try_cast(nullif(cg, '') as bigint) as cg,
        try_cast(nullif(sho, '') as bigint) as sho,
        try_cast(nullif(sv, '') as bigint) as sv,
        try_cast(nullif(ipouts, '') as double) as ip,
        try_cast(nullif(h, '') as bigint) as h,
        try_cast(nullif(er, '') as bigint) as er,
        try_cast(nullif(hr, '') as bigint) as hr,
        try_cast(nullif(bb, '') as bigint) as bb,
        try_cast(nullif(so, '') as bigint) as so,
        try_cast(nullif(baopp, '') as double) as avg,
        try_cast(nullif(era, '') as double) as era,
        try_cast(nullif(ibb, '') as bigint) as ibb,
        try_cast(nullif(wp, '') as bigint) as wp,
        try_cast(nullif(hbp, '') as bigint) as hbp,
        try_cast(nullif(bk, '') as bigint) as bk,
        try_cast(nullif(bfp, '') as bigint) as tbf,
        try_cast(nullif(gf, '') as bigint) as gf,
        try_cast(nullif(r, '') as bigint) as r,
        try_cast(nullif(sh, '') as bigint) as sh,
        try_cast(nullif(sf, '') as bigint) as sf,
        try_cast(nullif(gidp, '') as bigint) as gidp

    from source

)

select * from renamed
