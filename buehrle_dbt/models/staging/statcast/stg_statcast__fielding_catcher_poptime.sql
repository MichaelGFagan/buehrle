with

source as (

    select * from {{ source('statcast_fielding_leaderboards', 'catcher_poptime') }}

),

renamed as (

    select

        ---------- ids
        nullif(entity_id, '') as mlbam_id,
        nullif(team_id, '') as team_id,

        ---------- strings
        nullif(entity_name, '') as player_name,

        ---------- numerics
        try_cast(nullif(age, '') as bigint) as age,
        try_cast(nullif(maxeff_arm_2b_3b_sba, '') as double) as maxeff_arm_2b_3b_sba,
        try_cast(nullif(exchange_2b_3b_sba, '') as double) as exchange_2b_3b_sba,
        try_cast(nullif(pop_2b_sba_count, '') as bigint) as pop_2b_sba_count,
        try_cast(nullif(pop_2b_sba, '') as double) as pop_time_2b,
        try_cast(nullif(pop_2b_cs, '') as double) as pop_2b_cs,
        try_cast(nullif(pop_2b_sb, '') as double) as pop_2b_sb,
        try_cast(nullif(pop_3b_sba_count, '') as bigint) as pop_3b_sba_count,
        try_cast(nullif(pop_3b_sba, '') as double) as pop_3b_sba,
        try_cast(nullif(pop_3b_cs, '') as double) as pop_3b_cs,
        try_cast(nullif(pop_3b_sb, '') as double) as pop_3b_sb,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
