with

source as (

    select * from {{ source('chadwick_register', 'people') }}

),

renamed as (

    select

        ---------- ids
        nullif(key_person, '') as chadwick_person_key,
        nullif(key_uuid, '') as chadwick_uuid,
        nullif(key_mlbam, '') as mlbam_id,
        nullif(key_retro, '') as retro_id,
        nullif(key_bbref, '') as bbref_id,
        nullif(key_bbref_minors, '') as bbref_minors_id,
        nullif(key_fangraphs, '') as fangraphs_id,
        nullif(key_npb, '') as npb_id,
        nullif(key_sr_nfl, '') as sports_reference_nfl_id,
        nullif(key_sr_nba, '') as sports_reference_nba_id,
        nullif(key_sr_nhl, '') as sports_reference_nhl_id,
        nullif(key_wikidata, '') as wikidata_id,

        ---------- strings
        nullif(name_last, '') as name_last,
        nullif(name_first, '') as name_first,
        nullif(name_given, '') as name_given,
        nullif(name_suffix, '') as name_suffix,
        nullif(name_matrilineal, '') as name_matrilineal,
        nullif(name_nick, '') as name_nick,

        ---------- numerics
        try_cast(nullif(birth_year, '') as bigint) as birth_year,
        try_cast(nullif(birth_month, '') as bigint) as birth_month,
        try_cast(nullif(birth_day, '') as bigint) as birth_day,
        try_cast(nullif(death_year, '') as bigint) as death_year,
        try_cast(nullif(death_month, '') as bigint) as death_month,
        try_cast(nullif(death_day, '') as bigint) as death_day,
        try_cast(nullif(pro_played_first, '') as bigint) as pro_played_first,
        try_cast(nullif(pro_played_last, '') as bigint) as pro_played_last,
        try_cast(nullif(mlb_played_first, '') as bigint) as first_mlb_season,
        try_cast(nullif(mlb_played_last, '') as bigint) as last_mlb_season,
        try_cast(nullif(col_played_first, '') as bigint) as col_played_first,
        try_cast(nullif(col_played_last, '') as bigint) as col_played_last,
        try_cast(nullif(pro_managed_first, '') as bigint) as pro_managed_first,
        try_cast(nullif(pro_managed_last, '') as bigint) as pro_managed_last,
        try_cast(nullif(mlb_managed_first, '') as bigint) as mlb_managed_first,
        try_cast(nullif(mlb_managed_last, '') as bigint) as mlb_managed_last,
        try_cast(nullif(col_managed_first, '') as bigint) as col_managed_first,
        try_cast(nullif(col_managed_last, '') as bigint) as col_managed_last,
        try_cast(nullif(pro_umpired_first, '') as bigint) as pro_umpired_first,
        try_cast(nullif(pro_umpired_last, '') as bigint) as pro_umpired_last,
        try_cast(nullif(mlb_umpired_first, '') as bigint) as mlb_umpired_first,
        try_cast(nullif(mlb_umpired_last, '') as bigint) as mlb_umpired_last

    from source

)

select * from renamed
