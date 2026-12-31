-- Baseball Reference batting WAR, one row per player, season, and team. Stints
-- with the same team (a trade and a return in one season) are added together.
{% set bref_columns = batting_bref_columns() %}

with

war as (

    select
        *
        {{- renamed_columns(batting_bref_sources()) }}
    from {{ ref('stg_baseball_reference__batting_war') }}

)

select
    bbref_id,
    season,
    team,
    min(league) as league,
    sum(bwar) as bwar,
    sum(tob_lg) as tob_lg,
    sum(tb_lg) as tb_lg
    {{- total_columns(bref_columns) }}
from war
where bbref_id is not null
group by bbref_id, season, team
