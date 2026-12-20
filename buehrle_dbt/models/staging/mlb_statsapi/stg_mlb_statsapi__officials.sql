with

source as (

    select * from {{ source('mlb_statsapi_schedules', 'schedules_officials') }}

),

renamed as (

    select

        ---------- ids
        cast(game_pk as varchar) as game_pk,
        cast(official_id as varchar) as official_id,

        ---------- strings
        nullif(official_type, '') as official_type,
        nullif(official_full_name, '') as official_full_name

    from source

)

select * from renamed
