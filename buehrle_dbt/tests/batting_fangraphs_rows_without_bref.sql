{{ config(severity='warn') }}

-- Warns when FanGraphs batting rows since 1920 have no Baseball Reference row.
select
    fangraphs_id,
    player_name,
    season,
    team
from {{ ref('batting_team_seasons') }}
where season >= 1920
    and league is null
