-- Rates stored as fractions stay between 0 and 1.
select 'pitching_team_seasons' as mart, fangraphs_id
from {{ ref('pitching_team_seasons') }}
where bb_pct not between 0 and 1
    or k_pct not between 0 and 1
    or gb_pct not between 0 and 1
    or swing_pct not between 0 and 1
    or contact_pct not between 0 and 1
    or hard_hit_pct not between 0 and 1
union all

select 'pitching_seasons' as mart, fangraphs_id
from {{ ref('pitching_seasons') }}
where bb_pct not between 0 and 1
    or k_pct not between 0 and 1
    or gb_pct not between 0 and 1
    or swing_pct not between 0 and 1
    or contact_pct not between 0 and 1
    or hard_hit_pct not between 0 and 1
union all

select 'pitching_careers' as mart, fangraphs_id
from {{ ref('pitching_careers') }}
where bb_pct not between 0 and 1
    or k_pct not between 0 and 1
    or gb_pct not between 0 and 1
    or swing_pct not between 0 and 1
    or contact_pct not between 0 and 1
    or hard_hit_pct not between 0 and 1
