-- Position strings in the style of the Baseball Reference "Pos" column, from
-- Lahman appearances. Positions are listed by games played: 1 to 9 are the
-- fielding positions, O is outfield of unknown spot, D is designated hitter, H
-- is pinch hitter or runner. * marks a position played in at least
-- two thirds of team games. Positions with fewer than 10 games follow a /.
-- One row per player and grain: team_season, season, or career. This follows
-- the Baseball Reference format but is not guaranteed to match its strings.
with

appearances as (

    select
        people.bbref_id,
        appearances.season,
        teams.teamidbr as team,
        teams.g as team_games,
        appearances.g_p,
        appearances.g_c,
        appearances.g_1b,
        appearances.g_2b,
        appearances.g_3b,
        appearances.g_ss,
        appearances.g_lf,
        appearances.g_cf,
        appearances.g_rf,
        case
            when coalesce(appearances.g_lf, 0) + coalesce(appearances.g_cf, 0) + coalesce(appearances.g_rf, 0) = 0
                then appearances.g_of
        end as g_unknown_outfield,
        appearances.g_dh,
        -- Pinch hitting and pinch running share one code. The two counts
        -- can overlap, so take the larger.
        greatest(appearances.g_ph, appearances.g_pr) as g_pinch
    from {{ ref('stg_lahman__appearances') }} as appearances
    inner join {{ ref('stg_lahman__people') }} as people
        on appearances.lahman_id = people.lahman_id
    inner join {{ ref('stg_lahman__teams') }} as teams
        on appearances.season = teams.season
        and appearances.team = teams.team
    where people.bbref_id is not null

),

positions as (

    {% set positions = [
        ('1', 'g_p'), ('2', 'g_c'), ('3', 'g_1b'), ('4', 'g_2b'), ('5', 'g_3b'), ('6', 'g_ss'),
        ('7', 'g_lf'), ('8', 'g_cf'), ('9', 'g_rf'), ('O', 'g_unknown_outfield'),
        ('D', 'g_dh'), ('H', 'g_pinch')
    ] %}
    {%- for code, column in positions %}
    select bbref_id, season, team, '{{ code }}' as position, {{ column }} as games
    from appearances
    where {{ column }} > 0
    {% if not loop.last %}union all{% endif %}
    {%- endfor %}

),

team_games as (

    select bbref_id, season, team, max(team_games) as team_games
    from appearances
    group by bbref_id, season, team

),

grains as (

    {% set grains = [
        ('team_season', ['bbref_id', 'season', 'team']),
        ('season', ['bbref_id', 'season']),
        ('career', ['bbref_id'])
    ] %}
    {%- for grain, keys in grains %}
    select
        '{{ grain }}' as grain,
        position_games.bbref_id,
        {% if 'season' in keys %}position_games.season{% else %}null{% endif %} as season,
        {% if 'team' in keys %}position_games.team{% else %}null{% endif %} as team,
        position_games.position,
        position_games.games,
        schedule.team_games
    from (
        select {{ keys | join(', ') }}, position, sum(games) as games
        from positions
        group by {{ keys | join(', ') }}, position
    ) as position_games
    inner join (
        -- A traded player's season counts one team's schedule, not the sum.
        select {{ keys | join(', ') }}, sum(team_games) as team_games
        from (
            select
                {{ keys | join(', ') }}{% if 'season' not in keys %}, season{% endif %},
                max(team_games) as team_games
            from team_games
            group by {{ keys | join(', ') }}{% if 'season' not in keys %}, season{% endif %}
        ) as season_games
        group by {{ keys | join(', ') }}
    ) as schedule
        using ({{ keys | join(', ') }})
    {% if not loop.last %}union all{% endif %}
    {%- endfor %}

),

marked as (

    select
        *,
        case when games >= team_games * 2.0 / 3 then '*' || position else position end as label
    from grains

)

select
    grain,
    bbref_id,
    season,
    team,
    coalesce(string_agg(label, '' order by games desc, position) filter (where games >= 10), '')
        || coalesce('/' || string_agg(label, '' order by games desc, position) filter (where games < 10), '') as pos
from marked
group by grain, bbref_id, season, team
