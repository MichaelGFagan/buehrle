-- Baseball Reference pitching WAR, one row per player, season, and team. Stints
-- with the same team are added together.
{% set bref_columns = pitching_bref_columns() %}

with

war as (

    select
        *
        {{- renamed_columns(pitching_bref_sources()) }}
    from {{ ref('stg_baseball_reference__pitching_war') }}

)

select
    bbref_id,
    season,
    team,
    min(league) as league,
    sum(bwar) as bwar,
    case when count(er_lg) = count(*) then sum(er_lg) end as er_lg
    {{- total_columns(bref_columns) }}
from war
where bbref_id is not null
group by bbref_id, season, team
