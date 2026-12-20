with

source as (

    select * from {{ source('statcast_fielding_leaderboards', 'fielding_run_value') }}

),

renamed as (

    select

        ---------- ids
        nullif(id, '') as mlbam_id,

        ---------- strings
        nullif(name, '') as player_name,
        nullif("position", '') as field_position,

        ---------- numerics
        try_cast(nullif(total_runs, '') as double) as total_runs,
        try_cast(nullif(inf_of_runs, '') as double) as inf_of_runs,
        try_cast(nullif(range_runs, '') as double) as range_runs,
        try_cast(nullif(arm_runs, '') as double) as arm_runs,
        try_cast(nullif(dp_runs, '') as double) as dp_runs,
        try_cast(nullif(fielding_runs_prevented_on_rec1b, '') as double) as fielding_runs_prevented_on_rec1b,
        try_cast(nullif(catching_runs, '') as double) as catching_runs,
        try_cast(nullif(framing_runs, '') as double) as framing_runs,
        try_cast(nullif(throwing_runs, '') as double) as throwing_runs,
        try_cast(nullif(blocking_runs, '') as double) as blocking_runs,
        try_cast(nullif(outs_total, '') as bigint) as outs_total,
        try_cast(nullif(outs_2, '') as bigint) as outs_2,
        try_cast(nullif(outs_3, '') as bigint) as outs_3,
        try_cast(nullif(outs_4, '') as bigint) as outs_4,
        try_cast(nullif(outs_5, '') as bigint) as outs_5,
        try_cast(nullif(outs_6, '') as bigint) as outs_6,
        try_cast(nullif(outs_7, '') as bigint) as outs_7,
        try_cast(nullif(outs_8, '') as bigint) as outs_8,
        try_cast(nullif(outs_9, '') as bigint) as outs_9,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
