with

source as (

    select * from {{ source('statcast_fielding_leaderboards', 'outfielder_jump') }}

),

renamed as (

    select

        ---------- ids
        nullif(resp_fielder_id, '') as mlbam_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,

        ---------- numerics
        try_cast(nullif(year, '') as bigint) as season,
        try_cast(nullif(outs_above_average, '') as bigint) as outs_above_average,
        try_cast(nullif(outs_per_play, '') as double) as outs_per_play,
        try_cast(nullif(rel_league_burst_distance, '') as double) as rel_league_burst_distance,
        try_cast(nullif(rel_league_reaction_distance, '') as double) as rel_league_reaction_distance,
        try_cast(nullif(rel_league_routing_distance, '') as double) as rel_league_routing_distance,
        try_cast(nullif(rel_league_bootup_distance, '') as double) as rel_league_bootup_distance,
        try_cast(nullif(f_bootup_distance, '') as double) as f_bootup_distance,
        try_cast(nullif(n, '') as bigint) as n,
        try_cast(nullif(n_outs, '') as bigint) as n_outs

    from source

)

select * from renamed
