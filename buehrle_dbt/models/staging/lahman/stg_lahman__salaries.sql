with

source as (

    select * from {{ source('lahman', 'salaries') }}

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
        try_cast(nullif(salary, '') as bigint) as salary

    from source

)

select * from renamed
