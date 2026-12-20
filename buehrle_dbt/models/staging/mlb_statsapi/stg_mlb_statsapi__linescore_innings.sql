with

source as (

    select * from {{ source('mlb_statsapi_schedules', 'schedules_linescore_innings') }}

),

renamed as (

    select

        ---------- ids
        cast(game_pk as varchar) as game_pk,

        ---------- strings
        nullif(inning_ordinal, '') as inning_ordinal,

        ---------- numerics
        cast(inning_num as bigint) as inning_num,
        cast(home_runs as bigint) as home_runs,
        cast(home_hits as bigint) as home_hits,
        cast(home_errors as bigint) as home_errors,
        cast(home_left_on_base as bigint) as home_left_on_base,
        cast(away_runs as bigint) as away_runs,
        cast(away_hits as bigint) as away_hits,
        cast(away_errors as bigint) as away_errors,
        cast(away_left_on_base as bigint) as away_left_on_base

    from source

)

select * from renamed
