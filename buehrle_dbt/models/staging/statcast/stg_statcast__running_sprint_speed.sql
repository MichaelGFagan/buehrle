with

source as (

    select * from {{ source('statcast_running_leaderboards', 'sprint_speed') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as mlbam_id,
        nullif(team_id, '') as team_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,
        nullif(team, '') as team,
        nullif("position", '') as field_position,

        ---------- numerics
        try_cast(nullif(age, '') as bigint) as age,
        try_cast(nullif(competitive_runs, '') as bigint) as competitive_runs,
        try_cast(nullif(bolts, '') as bigint) as bolts,
        try_cast(nullif(hp_to_1b, '') as double) as hp_to_1b,
        try_cast(nullif(sprint_speed, '') as double) as sprint_speed,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
