with

source as (

    select * from {{ source('lahman', 'home_games') }}

),

renamed as (

    select

        ---------- strings
        nullif(leaguekey, '') as leaguekey,
        nullif(teamkey, '') as teamkey,
        nullif(parkkey, '') as parkkey,

        ---------- numerics
        try_cast(nullif(yearkey, '') as bigint) as yearkey,
        try_cast(nullif(games, '') as bigint) as games,
        try_cast(nullif(openings, '') as bigint) as openings,
        try_cast(nullif(attendance, '') as bigint) as attendance,

        ---------- dates
        try_cast(nullif(spanfirst, '') as date) as spanfirst,
        try_cast(nullif(spanlast, '') as date) as spanlast

    from source

)

select * from renamed
