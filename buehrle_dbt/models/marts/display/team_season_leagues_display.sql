select * replace (
    {{ display_integers(['games']) }}
)
from {{ ref('team_season_leagues') }}
