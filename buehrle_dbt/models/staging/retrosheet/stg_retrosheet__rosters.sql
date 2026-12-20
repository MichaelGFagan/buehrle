with

source as (

    select * from {{ source('retrosheet_rosters', 'rosters') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as retro_id,

        ---------- strings
        nullif(last_name, '') as last_name,
        nullif(first_name, '') as first_name,
        nullif(bats, '') as bats,
        nullif(throws, '') as throws,
        nullif(team, '') as team,
        nullif("position", '') as field_position,

        ---------- numerics
        try_cast(nullif(season, '') as bigint) as season

    from source

)

select * from renamed
