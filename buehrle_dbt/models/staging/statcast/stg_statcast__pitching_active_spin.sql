with

source as (

    select * from {{ source('statcast_pitching_leaderboards', 'active_spin') }}

),

renamed as (

    select

        ---------- ids
        nullif(entity_id, '') as mlbam_id,

        ---------- strings
        nullif(entity_name, '') as player_name,
        nullif(pitch_hand, '') as pitch_hand,
        nullif(spin_type, '') as spin_type,

        ---------- numerics
        try_cast(nullif(active_spin_fourseam, '') as double) as active_spin_fourseam,
        try_cast(nullif(active_spin_sinker, '') as double) as active_spin_sinker,
        try_cast(nullif(active_spin_cutter, '') as double) as active_spin_cutter,
        try_cast(nullif(active_spin_changeup, '') as double) as active_spin_changeup,
        try_cast(nullif(active_spin_splitter, '') as double) as active_spin_splitter,
        try_cast(nullif(active_spin_curve, '') as double) as active_spin_curve,
        try_cast(nullif(active_spin_slider, '') as double) as active_spin_slider,
        try_cast(nullif(active_spin_sweeper, '') as double) as active_spin_sweeper,
        try_cast(nullif(active_spin_slurve, '') as double) as active_spin_slurve,
        try_cast(nullif(year, '') as bigint) as season

    from source

)

select * from renamed
