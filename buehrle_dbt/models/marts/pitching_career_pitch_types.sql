-- Career pitching by pitch type, one row per player, tracking system, and pitch
-- type.
{{ pitch_type_totals('pitching', ref('int_pitching__fangraphs_pitch_types'), ['fangraphs_id'], keep_single=false) }}

select
    picked.fangraphs_id,
    careers.chadwick_person_key,
    careers.bbref_id,
    careers.mlbam_id,
    careers.retro_id,
    careers.player_name,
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
    picked.run_value_per_100,
    picked.stuff_plus,
    picked.location_plus,
    picked.pitching_plus,
    picked.pitchingbot_overall,
    picked.pitchingbot_stuff,
    picked.pitchingbot_command
from picked
inner join {{ ref('pitching_careers') }} as careers
    on picked.fangraphs_id = careers.fangraphs_id
where {{ has_pitch_type_data('pitching', 'picked') }}
