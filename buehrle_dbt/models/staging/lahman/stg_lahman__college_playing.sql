with

source as (

    select * from {{ source('lahman', 'college_playing') }}

),

renamed as (

    select

        ---------- ids
        nullif(playerid, '') as lahman_id,
        nullif(schoolid, '') as school_id,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season

    from source

)

select * from renamed
