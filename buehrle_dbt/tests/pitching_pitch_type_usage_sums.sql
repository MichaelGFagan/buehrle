-- Pitch type usage adds up to about 100% for each player-season and tracking
-- system. The pitchfx subtypes are left out because SL and CU contain them.
select fangraphs_id, season, tracking_system, sum(usage_pct) as usage_total
from {{ ref('pitching_pitch_types') }}
where not (tracking_system = 'pitchfx' and pitch_type in ('SLO', 'ST', 'CUO', 'CV'))
    and tracking_system != 'pitch_models'
    -- Unidentified pitches can overlap the named ones.
    and not (tracking_system = 'sports_info' and pitch_type = 'XX')
    and pitches >= 500
    -- Earlier seasons have gaps and overlaps in the FanGraphs source.
    and season >= 2021
group by fangraphs_id, season, tracking_system
having sum(usage_pct) not between 0.95 and 1.05
