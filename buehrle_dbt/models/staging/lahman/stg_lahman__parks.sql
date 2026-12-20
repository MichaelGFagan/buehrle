with

source as (

    select * from {{ source('lahman', 'parks') }}

),

renamed as (

    select

        ---------- ids
        nullif(id, '') as id,

        ---------- strings
        nullif(parkalias, '') as parkalias,
        nullif(parkkey, '') as parkkey,
        nullif(parkname, '') as parkname,
        nullif(city, '') as city,
        nullif(state, '') as state,
        nullif(country, '') as country

    from source

)

select * from renamed
