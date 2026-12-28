select * replace (
    {{ pitching_display_columns() }},
    {{ display_decimals(['er_lg'], 1) }}
)
from {{ ref('pitching_team_seasons') }}
