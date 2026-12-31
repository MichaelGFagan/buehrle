-- Season awards in the style of the Baseball Reference "Awards" column, from
-- Lahman: All-Star (AS), Cy Young (CYA), MVP, and Rookie of the Year (ROY) with
-- the finishing place in the vote, Gold Glove (GG), and Silver Slugger (SS).
-- One row per player and season.
with

{% set voted = {'Cy Young Award': 'CYA', 'Most Valuable Player': 'MVP', 'Rookie of the Year': 'ROY'} %}

vote_places as (

    select
        lahman_id,
        season,
        awardid,
        rank() over (partition by season, league, awardid order by pointswon desc) as place
    from {{ ref('stg_lahman__award_shares_players') }}

),

winners as (

    select distinct lahman_id, season, awardid
    from {{ ref('stg_lahman__awards_players') }}

),

awards as (

    select distinct lahman_id, season, 1 as award_order, 'AS' as award
    from {{ ref('stg_lahman__all_star_full') }}

    {%- for awardid, code in voted.items() %}

    union all

    -- Vote finishes, plus winners of years that have no vote totals.
    select
        lahman_id,
        season,
        {{ loop.index + 1 }} as award_order,
        '{{ code }}-' || min(place) as award
    from (
        select lahman_id, season, place
        from vote_places
        where awardid = '{{ awardid }}'

        union all

        select lahman_id, season, 1 as place
        from winners
        where awardid = '{{ awardid }}'
    ) as finishes
    group by lahman_id, season
    {%- endfor %}

    union all

    select lahman_id, season, 5 as award_order, 'GG' as award
    from winners
    where awardid = 'Gold Glove'

    union all

    select lahman_id, season, 6 as award_order, 'SS' as award
    from winners
    where awardid = 'Silver Slugger'

)

select
    people.bbref_id,
    awards.season,
    string_agg(awards.award, ',' order by awards.award_order) as awards
from awards
inner join {{ ref('stg_lahman__people') }} as people
    on awards.lahman_id = people.lahman_id
where people.bbref_id is not null
group by people.bbref_id, awards.season
