with

source as (

    select * from {{ source('retrosheet_schedules', 'schedules') }}

),

renamed as (

    select

        ---------- strings
        nullif(day_of_week, '') as day_of_week,
        nullif(visiting_team, '') as visiting_team,
        nullif(visiting_team_league, '') as visiting_team_league,
        nullif(home_team, '') as home_team,
        nullif(home_team_league, '') as home_team_league,
        nullif(day_night, '') as day_night,
        nullif(location, '') as location,
        nullif(postponement_cancellation, '') as postponement_cancellation,
        nullif(date_of_makeup, '') as makeup_date,

        ---------- numerics
        try_cast(nullif(game_num, '') as bigint) as game_num,
        try_cast(nullif(visiting_team_game_num, '') as bigint) as visiting_team_game_num,
        try_cast(nullif(home_team_game_num, '') as bigint) as home_team_game_num,

        ---------- dates
        cast(try_strptime(date, '%Y%m%d') as date) as game_date

    from source

)

select * from renamed
