with

source as (

    select * from {{ source('lahman', 'hall_of_fame') }}

),

renamed as (

    select

        ---------- ids
        nullif(playerid, '') as lahman_id,

        ---------- strings
        nullif(votedby, '') as votedby,
        nullif(inducted, '') as inducted,
        nullif(category, '') as category,
        nullif(needed_note, '') as needed_note,

        ---------- numerics
        try_cast(nullif(yearid, '') as bigint) as season,
        try_cast(nullif(ballots, '') as bigint) as ballots,
        try_cast(nullif(needed, '') as bigint) as needed,
        try_cast(nullif(votes, '') as bigint) as votes

    from source

)

select * from renamed
