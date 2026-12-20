with

source as (

    select * from {{ source('baseball_reference_draft', 'draft_results') }}

),

renamed as (

    select

        ---------- ids
        nullif(player_id, '') as bbref_id,
        nullif(team_id, '') as team_id,

        ---------- strings
        nullif(rnd, '') as round,
        nullif(dt, '') as draft_date,
        nullif(fr_rnd, '') as fr_rnd,
        nullif(tm, '') as team,
        nullif(signed, '') as signed,
        nullif(bonus, '') as bonus,
        nullif(name, '') as player_name,
        nullif(pos, '') as field_position,
        nullif(type, '') as type,
        nullif(drafted_out_of, '') as drafted_out_of,
        nullif(link, '') as link,
        nullif(id_type, '') as id_type,
        nullif(notes, '') as notes,
        nullif(draft_type, '') as draft_type,

        ---------- numerics
        try_cast(nullif(year, '') as bigint) as draft_year,
        try_cast(nullif(ov_pck, '') as bigint) as overall_pick,
        try_cast(nullif(rd_pck, '') as bigint) as round_pick,
        try_cast(nullif(war, '') as double) as war,
        try_cast(nullif(g, '') as bigint) as g,
        try_cast(nullif(ab, '') as bigint) as ab,
        try_cast(nullif(hr, '') as bigint) as hr,
        try_cast(nullif(ba, '') as double) as ba,
        try_cast(nullif(ops, '') as double) as ops,
        try_cast(nullif(gp, '') as bigint) as gp,
        try_cast(nullif(w, '') as bigint) as w,
        try_cast(nullif(l, '') as bigint) as l,
        try_cast(nullif(era, '') as double) as era,
        try_cast(nullif(whip, '') as double) as whip,
        try_cast(nullif(sv, '') as bigint) as sv

    from source

)

select * from renamed
