-- Nothing to format. It exists so every mart has a display view.
select *
from {{ ref('batting_season_minimums') }}
