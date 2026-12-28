-- Nothing to format. It exists so every mart has a display view.
select *
from {{ ref('pitching_season_minimums') }}
