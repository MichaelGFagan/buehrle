with

source as (

    select * from {{ source('retrosheet_umpires', 'umpires') }}

),

renamed as (

    select

        ---------- ids
        nullif(umpire_id, '') as umpire_id,

        ---------- strings
        nullif(last_name, '') as last_name,
        nullif(first_name, '') as first_name,

        ---------- numerics
        try_cast(nullif(season, '') as bigint) as season

    from source

)

select * from renamed
