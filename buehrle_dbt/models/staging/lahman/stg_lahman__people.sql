with

source as (

    select * from {{ source('lahman', 'people') }}

),

renamed as (

    select

        ---------- ids
        nullif(id, '') as id,
        nullif(playerid, '') as lahman_id,
        nullif(bbrefid, '') as bbref_id,
        nullif(retroid, '') as retro_id,

        ---------- strings
        nullif(birthcity, '') as birthcity,
        nullif(birthcountry, '') as birthcountry,
        nullif(birthstate, '') as birthstate,
        nullif(deathcountry, '') as deathcountry,
        nullif(deathstate, '') as deathstate,
        nullif(deathcity, '') as deathcity,
        nullif(namefirst, '') as namefirst,
        nullif(namelast, '') as namelast,
        nullif(namegiven, '') as namegiven,
        nullif(bats, '') as bats,
        nullif(throws, '') as throws,

        ---------- numerics
        try_cast(nullif(birthyear, '') as bigint) as birthyear,
        try_cast(nullif(birthmonth, '') as bigint) as birthmonth,
        try_cast(nullif(birthday, '') as bigint) as birthday,
        try_cast(nullif(deathyear, '') as bigint) as deathyear,
        try_cast(nullif(deathmonth, '') as bigint) as deathmonth,
        try_cast(nullif(deathday, '') as bigint) as deathday,
        try_cast(nullif(weight, '') as bigint) as weight,
        try_cast(nullif(height, '') as bigint) as height,

        ---------- dates
        try_cast(nullif(debut, '') as date) as debut,
        try_cast(nullif(finalgame, '') as date) as finalgame

    from source

)

select * from renamed
