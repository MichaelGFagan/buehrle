-- FanGraphs regular season pitching by pitch type. One row per FanGraphs source
-- row, tracking system, and pitch type.
{{ unpivot_pitch_types('pitching') }}
