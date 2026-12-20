{#- Shared by the pitching models. Add up counting stats and outs, then recompute
    the rate stats from the totals (see docs/scratch/pitching-marts-plan.md, section 4).
    Use pitching_sums() inside a grouped select and pitching_rates() in the select
    that reads it. ip is in baseball notation (221.1 is 221 and 1/3 innings), so
    innings are always added as outs. -#}

{% macro pitching_sums() %}
    cast(sum(w) as bigint) as w,
    cast(sum(l) as bigint) as l,
    cast(sum(g) as bigint) as g,
    cast(sum(gs) as bigint) as gs,
    cast(sum(cg) as bigint) as cg,
    cast(sum(sho) as bigint) as sho,
    cast(sum(sv) as bigint) as sv,
    cast(sum(outs) as bigint) as outs,
    cast(sum(h) as bigint) as h,
    cast(sum(r) as bigint) as r,
    cast(sum(er) as bigint) as er,
    cast(sum(hr) as bigint) as hr,
    cast(sum(bb) as bigint) as bb,
    cast(sum(ibb) as bigint) as ibb,
    cast(sum(so) as bigint) as so,
    cast(sum(hbp) as bigint) as hbp,
    cast(sum(bk) as bigint) as bk,
    cast(sum(wp) as bigint) as wp,
    cast(sum(tbf) as bigint) as tbf,
    -- ERA+ needs every row to have league earned runs, or the sum is partial.
    case when count(er_lg) = count(*) then sum(er_lg) end as er_lg,
    sum(fip * outs / 3.0) as fip_weighted,
    sum(case when fip is not null then outs / 3.0 end) as fip_weight,
    sum(bwar) as bwar,
    sum(fwar) as fwar
{% endmacro %}

{% macro pitching_rates() %}
    floor(outs / 3) + (outs % 3) / 10.0 as ip,
    w / nullif(w + l, 0) as win_pct,
    9 * er / nullif(outs / 3.0, 0) as era,
    100 * er_lg / nullif(er, 0) as era_plus,
    fip_weighted / nullif(fip_weight, 0) as fip,
    (bb + h) / nullif(outs / 3.0, 0) as whip,
    9 * h / nullif(outs / 3.0, 0) as h_9,
    9 * hr / nullif(outs / 3.0, 0) as hr_9,
    9 * bb / nullif(outs / 3.0, 0) as bb_9,
    9 * so / nullif(outs / 3.0, 0) as k_9,
    so / nullif(bb, 0) as k_bb
{% endmacro %}
