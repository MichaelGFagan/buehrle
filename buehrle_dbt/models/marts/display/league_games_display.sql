select * replace (
    {{ display_decimals(['games'], 1) }}
)
from {{ ref('league_games') }}
