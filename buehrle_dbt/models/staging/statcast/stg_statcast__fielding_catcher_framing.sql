with

source as (

    select * from {{ source('statcast_fielding_leaderboards', 'catcher_framing') }}

),

renamed as (

    select

        ---------- ids
        nullif(id, '') as mlbam_id,

        ---------- strings
        nullif(name, '') as player_name,

        ---------- numerics
        try_cast(nullif(pitches, '') as bigint) as pitches,
        try_cast(nullif(rv_tot, '') as double) as framing_runs,
        try_cast(nullif(pct_tot, '') as double) as pct_tot,
        try_cast(nullif(rv_11, '') as bigint) as rv_11,
        try_cast(nullif(pct_11, '') as double) as pct_11,
        try_cast(nullif(rv_12, '') as bigint) as rv_12,
        try_cast(nullif(pct_12, '') as double) as pct_12,
        try_cast(nullif(rv_13, '') as bigint) as rv_13,
        try_cast(nullif(pct_13, '') as double) as pct_13,
        try_cast(nullif(rv_14, '') as bigint) as rv_14,
        try_cast(nullif(pct_14, '') as double) as pct_14,
        try_cast(nullif(rv_16, '') as bigint) as rv_16,
        try_cast(nullif(pct_16, '') as double) as pct_16,
        try_cast(nullif(rv_17, '') as bigint) as rv_17,
        try_cast(nullif(pct_17, '') as double) as pct_17,
        try_cast(nullif(rv_18, '') as bigint) as rv_18,
        try_cast(nullif(pct_18, '') as double) as pct_18,
        try_cast(nullif(rv_19, '') as bigint) as rv_19,
        try_cast(nullif(pct_19, '') as double) as pct_19,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
