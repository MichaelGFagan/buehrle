-- FanGraphs regular season batting by pitch type. One row per FanGraphs source
-- row, tracking system, and pitch type.
{{ unpivot_pitch_types('batting') }}
