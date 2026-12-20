with

source as (

    select * from {{ source('lahman', 'franchises') }}

),

renamed as (

    select

        ---------- ids
        nullif(franchid, '') as franchise_id,

        ---------- strings
        nullif(franchname, '') as franchname,
        nullif(active, '') as active,
        nullif(naassoc, '') as naassoc

    from source

)

select * from renamed
