with

source as (

    select * from {{ source('lahman', 'series_post') }}

),

renamed as (

    select

        ---------- strings
        nullif(round, '') as round,
        nullif(teamidwinner, '') as teamidwinner,
        nullif(lgidwinner, '') as lgidwinner,
        nullif(teamidloser, '') as teamidloser,
        nullif(lgidloser, '') as lgidloser,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season,
        try_cast(nullif(wins, '') as bigint) as wins,
        try_cast(nullif(losses, '') as bigint) as losses,
        try_cast(nullif(ties, '') as bigint) as ties

    from source

)

select * from renamed
