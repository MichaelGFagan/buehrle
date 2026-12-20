with

source as (

    select * from {{ source('lahman', 'awards_players') }}

),

renamed as (

    select

        ---------- ids
        nullif(playerid, '') as lahman_id,

        ---------- strings
        nullif(awardid, '') as awardid,
        nullif(lgid, '') as league,
        nullif(tie, '') as tie,
        nullif(notes, '') as notes,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season

    from source

)

select * from renamed
