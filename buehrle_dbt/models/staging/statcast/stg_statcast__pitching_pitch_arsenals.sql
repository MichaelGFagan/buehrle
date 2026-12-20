with

source as (

    select * from {{ source('statcast_pitching_leaderboards', 'pitch_arsenals') }}

),

renamed as (

    select

        ---------- ids
        nullif(pitcher, '') as mlbam_id,

        ---------- strings
        nullif(last_name_first_name, '') as player_name_last_first,
        nullif(arsenal_type, '') as arsenal_type,
        nullif(ff_n, '') as ff_n,
        nullif(si_n, '') as si_n,
        nullif(fc_n, '') as fc_n,
        nullif(sl_n, '') as sl_n,
        nullif(ch_n, '') as ch_n,
        nullif(cu_n, '') as cu_n,
        nullif(fs_n, '') as fs_n,
        nullif(kn_n, '') as kn_n,
        nullif(st_n, '') as st_n,
        nullif(sv_n, '') as sv_n,
        nullif(ff_avg_vert_break, '') as ff_avg_vert_break,
        nullif(si_avg_vert_break, '') as si_avg_vert_break,
        nullif(fc_avg_vert_break, '') as fc_avg_vert_break,
        nullif(sl_avg_vert_break, '') as sl_avg_vert_break,
        nullif(ch_avg_vert_break, '') as ch_avg_vert_break,
        nullif(cu_avg_vert_break, '') as cu_avg_vert_break,
        nullif(fs_avg_vert_break, '') as fs_avg_vert_break,
        nullif(kn_avg_vert_break, '') as kn_avg_vert_break,
        nullif(st_avg_vert_break, '') as st_avg_vert_break,
        nullif(sv_avg_vert_break, '') as sv_avg_vert_break,

        ---------- numerics
        try_cast(nullif(ff_avg_speed, '') as double) as ff_avg_speed,
        try_cast(nullif(si_avg_speed, '') as double) as si_avg_speed,
        try_cast(nullif(fc_avg_speed, '') as double) as fc_avg_speed,
        try_cast(nullif(sl_avg_speed, '') as double) as sl_avg_speed,
        try_cast(nullif(ch_avg_speed, '') as double) as ch_avg_speed,
        try_cast(nullif(cu_avg_speed, '') as double) as cu_avg_speed,
        try_cast(nullif(fs_avg_speed, '') as double) as fs_avg_speed,
        try_cast(nullif(kn_avg_speed, '') as double) as kn_avg_speed,
        try_cast(nullif(st_avg_speed, '') as double) as st_avg_speed,
        try_cast(nullif(sv_avg_speed, '') as double) as sv_avg_speed,
        try_cast(nullif(year, '') as bigint) as season,
        try_cast(nullif(ff_avg_spin, '') as bigint) as ff_avg_spin,
        try_cast(nullif(si_avg_spin, '') as bigint) as si_avg_spin,
        try_cast(nullif(fc_avg_spin, '') as bigint) as fc_avg_spin,
        try_cast(nullif(sl_avg_spin, '') as bigint) as sl_avg_spin,
        try_cast(nullif(ch_avg_spin, '') as bigint) as ch_avg_spin,
        try_cast(nullif(cu_avg_spin, '') as bigint) as cu_avg_spin,
        try_cast(nullif(fs_avg_spin, '') as bigint) as fs_avg_spin,
        try_cast(nullif(kn_avg_spin, '') as bigint) as kn_avg_spin,
        try_cast(nullif(st_avg_spin, '') as bigint) as st_avg_spin,
        try_cast(nullif(sv_avg_spin, '') as bigint) as sv_avg_spin,
        try_cast(nullif(ff_avg_break_x, '') as double) as ff_avg_break_x,
        try_cast(nullif(si_avg_break_x, '') as double) as si_avg_break_x,
        try_cast(nullif(fc_avg_break_x, '') as double) as fc_avg_break_x,
        try_cast(nullif(sl_avg_break_x, '') as double) as sl_avg_break_x,
        try_cast(nullif(ch_avg_break_x, '') as double) as ch_avg_break_x,
        try_cast(nullif(cu_avg_break_x, '') as double) as cu_avg_break_x,
        try_cast(nullif(fs_avg_break_x, '') as double) as fs_avg_break_x,
        try_cast(nullif(kn_avg_break_x, '') as double) as kn_avg_break_x,
        try_cast(nullif(st_avg_break_x, '') as double) as st_avg_break_x,
        try_cast(nullif(sv_avg_break_x, '') as double) as sv_avg_break_x,
        try_cast(nullif(ff_avg_break_z, '') as double) as ff_avg_break_z,
        try_cast(nullif(si_avg_break_z, '') as double) as si_avg_break_z,
        try_cast(nullif(fc_avg_break_z, '') as double) as fc_avg_break_z,
        try_cast(nullif(sl_avg_break_z, '') as double) as sl_avg_break_z,
        try_cast(nullif(ch_avg_break_z, '') as double) as ch_avg_break_z,
        try_cast(nullif(cu_avg_break_z, '') as double) as cu_avg_break_z,
        try_cast(nullif(fs_avg_break_z, '') as double) as fs_avg_break_z,
        try_cast(nullif(kn_avg_break_z, '') as double) as kn_avg_break_z,
        try_cast(nullif(st_avg_break_z, '') as double) as st_avg_break_z,
        try_cast(nullif(sv_avg_break_z, '') as double) as sv_avg_break_z

    from source

)

select * from renamed
