with

source as (

    select * from {{ source('statcast_pitching_leaderboards', 'pitch_movement') }}

),

renamed as (

    select

        ---------- ids
        nullif(pitcher_id, '') as mlbam_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,
        nullif(team_name, '') as team_name,
        nullif(team_name_abbrev, '') as team_name_abbrev,
        nullif(pitch_hand, '') as pitch_hand,
        nullif(pitch_type, '') as pitch_type,
        nullif(pitch_type_name, '') as pitch_type_name,

        ---------- numerics
        try_cast(nullif(year, '') as bigint) as season,
        try_cast(nullif(avg_speed, '') as double) as avg_speed,
        try_cast(nullif(pitches_thrown, '') as bigint) as pitches_thrown,
        try_cast(nullif(total_pitches, '') as bigint) as total_pitches,
        try_cast(nullif(pitches_per_game, '') as double) as pitches_per_game,
        try_cast(nullif(pitch_per, '') as double) as pitch_per,
        try_cast(nullif(pitcher_break_z, '') as double) as pitcher_break_z,
        try_cast(nullif(league_break_z, '') as double) as league_break_z,
        try_cast(nullif(diff_z, '') as double) as diff_z,
        try_cast(nullif(rise, '') as bigint) as rise,
        try_cast(nullif(pitcher_break_z_induced, '') as double) as pitcher_break_z_induced,
        try_cast(nullif(pitcher_break_x, '') as double) as pitcher_break_x,
        try_cast(nullif(league_break_x, '') as double) as league_break_x,
        try_cast(nullif(diff_x, '') as double) as diff_x,
        try_cast(nullif(tail, '') as bigint) as tail,
        try_cast(nullif(percent_rank_diff_z, '') as double) as percent_rank_diff_z,
        try_cast(nullif(percent_rank_diff_x, '') as double) as percent_rank_diff_x

    from source

)

select * from renamed
