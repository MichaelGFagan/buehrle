with

source as (

    select * from {{ source('statcast_fielding_leaderboards', 'outs_above_average') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as mlbam_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,
        nullif(display_team_name, '') as display_team_name,
        nullif(primary_pos_formatted, '') as primary_pos_formatted,
        nullif(actual_success_rate_formatted, '') as actual_success_rate_formatted,
        nullif(adj_estimated_success_rate_formatted, '') as adj_estimated_success_rate_formatted,
        nullif(diff_success_rate_formatted, '') as diff_success_rate_formatted,

        ---------- numerics
        try_cast(nullif(year, '') as bigint) as season,
        try_cast(nullif(fielding_runs_prevented, '') as double) as fielding_runs_prevented,
        try_cast(nullif(outs_above_average, '') as double) as oaa,
        try_cast(nullif(outs_above_average_infront, '') as bigint) as outs_above_average_infront,
        try_cast(nullif(outs_above_average_lateral_toward3bline, '') as bigint) as outs_above_average_lateral_toward3bline,
        try_cast(nullif(outs_above_average_lateral_toward1bline, '') as bigint) as outs_above_average_lateral_toward1bline,
        try_cast(nullif(outs_above_average_behind, '') as bigint) as outs_above_average_behind,
        try_cast(nullif(outs_above_average_rhh, '') as bigint) as outs_above_average_rhh,
        try_cast(nullif(outs_above_average_lhh, '') as bigint) as outs_above_average_lhh,
        try_cast(nullif("position", '') as bigint) as field_position

    from source

)

select * from renamed
