select * replace (
    {{ batting_display_columns() }},
    {{ display_decimals(['tob_lg', 'tb_lg'], 1) }}
)
from {{ ref('batting_team_seasons') }}
