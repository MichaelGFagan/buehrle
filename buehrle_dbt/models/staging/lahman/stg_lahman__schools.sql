with

source as (

    select * from {{ source('lahman', 'schools') }}

),

renamed as (

    select

        ---------- ids
        nullif(schoolid, '') as school_id,

        ---------- strings
        nullif(name_full, '') as name_full,
        nullif(city, '') as city,
        nullif(state, '') as state,
        nullif(country, '') as country

    from source

)

select * from renamed
