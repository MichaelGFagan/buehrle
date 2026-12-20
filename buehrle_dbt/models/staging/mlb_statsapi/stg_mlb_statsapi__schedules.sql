with

source as (

    select * from {{ source('mlb_statsapi_schedules', 'schedules') }}

),

renamed as (

    select

        ---------- ids
        cast(game_pk as varchar) as game_pk,
        nullif(calendar_event_id, '') as calendar_event_id,
        cast(home_team_id as varchar) as home_team_id,
        cast(away_team_id as varchar) as away_team_id,
        cast(venue_id as varchar) as venue_id,
        cast(winning_pitcher_id as varchar) as winning_pitcher_id,
        cast(losing_pitcher_id as varchar) as losing_pitcher_id,
        cast(save_pitcher_id as varchar) as save_pitcher_id,
        cast(series_status_winning_team_id as varchar) as series_status_winning_team_id,
        cast(series_status_losing_team_id as varchar) as series_status_losing_team_id,

        ---------- strings
        nullif(game_guid, '') as game_guid,
        nullif(link, '') as link,
        nullif(game_type, '') as game_type,
        nullif(day_night, '') as day_night,
        nullif(double_header, '') as double_header,
        nullif(series_description, '') as series_description,
        nullif(tiebreaker, '') as tiebreaker,
        nullif(if_necessary, '') as if_necessary,
        nullif(if_necessary_description, '') as if_necessary_description,
        nullif(gameday_type, '') as gameday_type,
        nullif(record_source, '') as record_source,
        nullif(status_abstract, '') as status_abstract,
        nullif(status_abstract_code, '') as status_abstract_code,
        nullif(status_coded, '') as status_coded,
        nullif(status_detailed, '') as status_detailed,
        nullif(status_status_code, '') as status_status_code,
        nullif(home_team_name, '') as home_team_name,
        nullif(away_team_name, '') as away_team_name,
        nullif(venue_name, '') as venue_name,
        nullif(content_link, '') as content_link,
        nullif(winning_pitcher_name, '') as winning_pitcher_name,
        nullif(losing_pitcher_name, '') as losing_pitcher_name,
        nullif(save_pitcher_name, '') as save_pitcher_name,
        nullif(weather_condition, '') as weather_condition,
        nullif(series_status_result, '') as series_status_result,
        nullif(series_status_description, '') as series_status_description,
        nullif(series_status_short_description, '') as series_status_short_description,
        nullif(inning_state, '') as inning_state,
        nullif(weather_wind, '') as weather_wind,

        ---------- numerics
        try_cast(nullif(season, '') as bigint) as season,
        try_cast(nullif(season_display, '') as bigint) as season_display,
        cast(scheduled_innings as bigint) as scheduled_innings,
        cast(game_number as bigint) as game_number,
        cast(games_in_series as bigint) as games_in_series,
        cast(series_game_number as bigint) as series_game_number,
        cast(inning_break_length as bigint) as inning_break_length,
        cast(home_score as bigint) as home_score,
        cast(away_score as bigint) as away_score,
        cast(home_series_number as bigint) as home_series_number,
        cast(away_series_number as bigint) as away_series_number,
        cast(home_record_wins as bigint) as home_record_wins,
        cast(home_record_losses as bigint) as home_record_losses,
        try_cast(nullif(home_record_pct, '') as double) as home_record_pct,
        cast(away_record_wins as bigint) as away_record_wins,
        cast(away_record_losses as bigint) as away_record_losses,
        try_cast(nullif(away_record_pct, '') as double) as away_record_pct,
        cast(attendance as bigint) as attendance,
        cast(game_duration_minutes as bigint) as game_duration_minutes,
        try_cast(nullif(weather_temp, '') as bigint) as weather_temp,
        cast(series_status_wins as bigint) as series_status_wins,
        cast(series_status_losses as bigint) as series_status_losses,
        cast(series_status_total_games as bigint) as series_status_total_games,
        cast(series_status_game_number as bigint) as series_status_game_number,
        cast(current_inning as bigint) as current_inning,
        cast(balls as bigint) as balls,
        cast(strikes as bigint) as strikes,
        cast(outs as bigint) as outs,
        cast(home_line_runs as bigint) as home_line_runs,
        cast(home_line_hits as bigint) as home_line_hits,
        cast(home_line_errors as bigint) as home_line_errors,
        cast(away_line_runs as bigint) as away_line_runs,
        cast(away_line_hits as bigint) as away_line_hits,
        cast(away_line_errors as bigint) as away_line_errors,
        cast(home_line_lob as bigint) as home_line_lob,
        cast(away_line_lob as bigint) as away_line_lob,

        ---------- booleans
        cast(public_facing as boolean) as public_facing,
        cast(reverse_home_away_status as boolean) as reverse_home_away_status,
        cast(is_tie as boolean) as is_tie,
        cast(status_start_time_tbd as boolean) as status_start_time_tbd,
        cast(home_is_winner as boolean) as home_is_winner,
        cast(away_is_winner as boolean) as away_is_winner,
        cast(home_split_squad as boolean) as home_split_squad,
        cast(away_split_squad as boolean) as away_split_squad,
        cast(no_hitter as boolean) as no_hitter,
        cast(perfect_game as boolean) as perfect_game,
        cast(home_team_no_hitter as boolean) as home_team_no_hitter,
        cast(home_team_perfect_game as boolean) as home_team_perfect_game,
        cast(away_team_no_hitter as boolean) as away_team_no_hitter,
        cast(away_team_perfect_game as boolean) as away_team_perfect_game,
        cast(series_status_is_over as boolean) as series_status_is_over,
        cast(series_status_is_tied as boolean) as series_status_is_tied,
        cast(is_top_inning as boolean) as is_top_inning,

        ---------- dates
        try_cast(nullif(game_date, '') as date) as game_date,
        try_cast(nullif(official_date, '') as date) as official_date,
        try_cast(nullif(first_pitch, '') as date) as first_pitch

    from source

)

select * from renamed
