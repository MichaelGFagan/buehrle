with

source as (

    select * from {{ source('lahman', 'appearances') }}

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
        try_cast(nullif(g_all, '') as bigint) as g_all,
        try_cast(nullif(gs, '') as bigint) as gs,
        try_cast(nullif(g_batting, '') as bigint) as g_batting,
        try_cast(nullif(g_defense, '') as bigint) as g_defense,
        try_cast(nullif(g_p, '') as bigint) as g_p,
        try_cast(nullif(g_c, '') as bigint) as g_c,
        try_cast(nullif(g_1b, '') as bigint) as g_1b,
        try_cast(nullif(g_2b, '') as bigint) as g_2b,
        try_cast(nullif(g_3b, '') as bigint) as g_3b,
        try_cast(nullif(g_ss, '') as bigint) as g_ss,
        try_cast(nullif(g_lf, '') as bigint) as g_lf,
        try_cast(nullif(g_cf, '') as bigint) as g_cf,
        try_cast(nullif(g_rf, '') as bigint) as g_rf,
        try_cast(nullif(g_of, '') as bigint) as g_of,
        try_cast(nullif(g_dh, '') as bigint) as g_dh,
        try_cast(nullif(g_ph, '') as bigint) as g_ph,
        try_cast(nullif(g_pr, '') as bigint) as g_pr

    from source

)

select * from renamed
