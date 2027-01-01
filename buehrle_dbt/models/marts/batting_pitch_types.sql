-- Batting by pitch type, one row per player, season, tracking system, and
-- pitch type. Teams are combined.
{{ pitch_type_totals('batting', ref('int_batting__fangraphs_pitch_types'), ['fangraphs_id', 'season'], keep_single=true) }}

select
    picked.fangraphs_id,
    seasons.chadwick_person_key,
    seasons.bbref_id,
    seasons.mlbam_id,
    seasons.retro_id,
    seasons.player_name,
    picked.season,
    seasons.team,
    picked.tracking_system,
    picked.pitch_type,
    picked.pitches,
    picked.usage_pct,
    picked.velocity,
    picked.horizontal_movement,
    picked.vertical_movement,
    picked.spin_rate,
    picked.arm_angle,
    picked.run_value,
    picked.run_value_per_100
from picked
inner join {{ ref('batting_seasons') }} as seasons
    on picked.fangraphs_id = seasons.fangraphs_id
    and picked.season = seasons.season
where {{ has_pitch_type_data('batting', 'picked') }}
