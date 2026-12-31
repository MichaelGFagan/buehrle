-- Games finished from Lahman, one row per player, season, and team. Team is the
-- Baseball Reference team code.
select
    people.bbref_id,
    pitching.season,
    teams.teamidbr as team,
    cast(sum(pitching.gf) as bigint) as gf
from {{ ref('stg_lahman__pitching') }} as pitching
inner join {{ ref('stg_lahman__people') }} as people
    on pitching.lahman_id = people.lahman_id
inner join {{ ref('stg_lahman__teams') }} as teams
    on pitching.season = teams.season
    and pitching.team = teams.team
where people.bbref_id is not null
group by people.bbref_id, pitching.season, teams.teamidbr
