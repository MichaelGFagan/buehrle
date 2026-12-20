with

source as (

    select * from {{ source('lahman', 'teams') }}

),

renamed as (

    select

        ---------- ids
        nullif(franchid, '') as franchise_id,
        nullif(divid, '') as division_id,

        ---------- strings
        nullif(lgid, '') as league,
        nullif(teamid, '') as team,
        nullif(divwin, '') as divwin,
        nullif(wcwin, '') as wcwin,
        nullif(lgwin, '') as lgwin,
        nullif(wswin, '') as wswin,
        nullif(name, '') as name,
        nullif(park, '') as park,
        nullif(teamidbr, '') as teamidbr,
        nullif(teamidlahman45, '') as teamidlahman45,
        nullif(teamidretro, '') as teamidretro,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season,
        try_cast(nullif(rank, '') as bigint) as rank,
        try_cast(nullif(g, '') as bigint) as g,
        try_cast(nullif(ghome, '') as bigint) as ghome,
        try_cast(nullif(w, '') as bigint) as w,
        try_cast(nullif(l, '') as bigint) as l,
        try_cast(nullif(r, '') as bigint) as r,
        try_cast(nullif(ab, '') as bigint) as ab,
        try_cast(nullif(h, '') as bigint) as h,
        try_cast(nullif(_2b, '') as bigint) as doubles,
        try_cast(nullif(_3b, '') as bigint) as triples,
        try_cast(nullif(hr, '') as bigint) as hr,
        try_cast(nullif(bb, '') as bigint) as bb,
        try_cast(nullif(so, '') as bigint) as so,
        try_cast(nullif(sb, '') as bigint) as sb,
        try_cast(nullif(cs, '') as bigint) as cs,
        try_cast(nullif(hbp, '') as bigint) as hbp,
        try_cast(nullif(sf, '') as bigint) as sf,
        try_cast(nullif(ra, '') as bigint) as ra,
        try_cast(nullif(er, '') as bigint) as er,
        try_cast(nullif(era, '') as double) as era,
        try_cast(nullif(cg, '') as bigint) as cg,
        try_cast(nullif(sho, '') as bigint) as sho,
        try_cast(nullif(sv, '') as bigint) as sv,
        try_cast(nullif(ipouts, '') as bigint) as ipouts,
        try_cast(nullif(ha, '') as bigint) as ha,
        try_cast(nullif(hra, '') as bigint) as hra,
        try_cast(nullif(bba, '') as bigint) as bba,
        try_cast(nullif(soa, '') as bigint) as soa,
        try_cast(nullif(e, '') as bigint) as e,
        try_cast(nullif(dp, '') as bigint) as dp,
        try_cast(nullif(fp, '') as double) as fp,
        try_cast(nullif(attendance, '') as bigint) as attendance,
        try_cast(nullif(bpf, '') as bigint) as bpf,
        try_cast(nullif(ppf, '') as bigint) as ppf

    from source

)

select * from renamed
