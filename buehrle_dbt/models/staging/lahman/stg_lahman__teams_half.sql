with

source as (

    select * from {{ source('lahman', 'teams_half') }}

),

renamed as (

    select

        ---------- ids
        nullif(divid, '') as division_id,

        ---------- strings
        nullif(lgid, '') as league,
        nullif(teamid, '') as team,
        nullif(divwin, '') as divwin,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season,
        try_cast(nullif(half, '') as bigint) as half,
        try_cast(nullif(rank, '') as bigint) as rank,
        try_cast(nullif(g, '') as bigint) as g,
        try_cast(nullif(w, '') as bigint) as w,
        try_cast(nullif(l, '') as bigint) as l

    from source

)

select * from renamed
