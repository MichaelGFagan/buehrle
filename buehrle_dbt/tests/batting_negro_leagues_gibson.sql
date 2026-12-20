-- Josh Gibson (gibsojo99) must have a match in the Negro League crosswalk.
select 'gibsojo99 has no match' as failed_check
where not exists (
    select 1
    from {{ ref('int_player_crosswalk__negro_leagues') }}
    where bbref_id = 'gibsojo99'
)
