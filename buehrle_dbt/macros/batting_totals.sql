{#- Shared by batting_seasons and batting_careers. Both add up batting_team_seasons
    rows, then recompute the rate stats from the totals. Use batting_sums() inside
    a grouped select and batting_rates() in the select that reads it. -#}

{% macro batting_sums() %}
    cast(sum(g) as bigint) as g,
    cast(sum(pa) as bigint) as pa,
    cast(sum(ab) as bigint) as ab,
    cast(sum(r) as bigint) as r,
    cast(sum(h) as bigint) as h,
    cast(sum(doubles) as bigint) as doubles,
    cast(sum(triples) as bigint) as triples,
    cast(sum(hr) as bigint) as hr,
    cast(sum(rbi) as bigint) as rbi,
    cast(sum(sb) as bigint) as sb,
    cast(sum(cs) as bigint) as cs,
    cast(sum(bb) as bigint) as bb,
    cast(sum(so) as bigint) as so,
    cast(sum(tb) as bigint) as tb,
    cast(sum(gdp) as bigint) as gdp,
    cast(sum(hbp) as bigint) as hbp,
    cast(sum(sh) as bigint) as sh,
    cast(sum(sf) as bigint) as sf,
    cast(sum(ibb) as bigint) as ibb,
    -- OPS+ needs every row to have league totals, or the sum is partial.
    case when count(tob_lg) = count(*) then sum(tob_lg) end as tob_lg,
    case when count(tb_lg) = count(*) then sum(tb_lg) end as tb_lg,
    -- IBB, SF, and HBP were not recorded in some seasons. Count them as zero in formulas.
    sum(woba * (ab + bb - coalesce(ibb, 0) + coalesce(sf, 0) + coalesce(hbp, 0))) as woba_weighted,
    sum(case when woba is not null then ab + bb - coalesce(ibb, 0) + coalesce(sf, 0) + coalesce(hbp, 0) end) as woba_weight,
    sum(wrc_plus * pa) as wrc_plus_weighted,
    sum(case when wrc_plus is not null then pa end) as wrc_plus_weight,
    sum(bwar) as bwar,
    sum(fwar) as fwar
{% endmacro %}

{% macro batting_rates() %}
    h / nullif(ab, 0) as avg,
    (h + bb + coalesce(hbp, 0)) / nullif(ab + bb + coalesce(hbp, 0) + coalesce(sf, 0), 0) as obp,
    tb / nullif(ab, 0) as slg,
    (h + bb + coalesce(hbp, 0)) / nullif(ab + bb + coalesce(hbp, 0) + coalesce(sf, 0), 0) + tb / nullif(ab, 0) as ops,
    100 * ((h + bb + coalesce(hbp, 0)) / nullif(tob_lg, 0) + tb / nullif(tb_lg, 0) - 1) as ops_plus,
    woba_weighted / nullif(woba_weight, 0) as woba,
    wrc_plus_weighted / nullif(wrc_plus_weight, 0) as wrc_plus
{% endmacro %}
