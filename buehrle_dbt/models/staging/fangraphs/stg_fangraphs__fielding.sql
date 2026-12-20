with

source as (

    select * from {{ source('fangraphs', 'fielding') }}

),

renamed as (

    select

        ---------- ids
        cast(playerid as varchar) as fangraphs_id,
        cast(mlbamid as varchar) as mlbam_id,
        cast(player_team_id as varchar) as player_team_id,

        ---------- strings
        {{ strip_html('name') }} as player_name,
        {{ strip_html('team') }} as team,
        nullif(pos, '') as pos,
        nullif("position", '') as field_position,
        nullif(player_name, '') as player_name_source,
        nullif(player_name_route, '') as player_name_route,
        nullif(position_db, '') as position_db,
        nullif(team_name, '') as team_name,
        nullif(team_name_abb, '') as team_name_abb,
        nullif(leg, '') as leg,

        ---------- numerics
        cast(season as bigint) as season,
        cast(season_min as bigint) as season_min,
        cast(season_max as bigint) as season_max,
        cast(g as bigint) as g,
        cast(gs as bigint) as gs,
        cast(inn as double) as inn,
        cast(po as bigint) as po,
        cast(a as bigint) as a,
        cast(e as bigint) as e,
        cast(fe as double) as fe,
        cast(te as double) as te,
        cast(dp as bigint) as dp,
        cast(dps as double) as dps,
        cast(dpt as double) as dpt,
        cast(dpf as double) as dpf,
        cast(scp as double) as scp,
        cast(sb as bigint) as sb_against,
        cast(cs as bigint) as cs_by_catcher,
        cast(pb as bigint) as pb,
        cast(wp as double) as wp,
        cast(fp as double) as fp,
        cast(tz as double) as tz,
        cast(r_sb as double) as r_sb,
        cast(r_gdp as double) as r_gdp,
        cast(r_arm as double) as r_arm,
        cast(r_gfp as double) as r_gfp,
        cast(r_pm as double) as r_pm,
        cast(r_sz as double) as r_sz,
        cast(r_cera as double) as r_cera,
        cast(drs as double) as drs,
        cast(biz as double) as biz,
        cast(plays as double) as plays,
        cast(rzr as double) as rzr,
        cast(ooz as double) as ooz,
        cast(fsr as double) as fsr,
        cast(cpp as double) as cpp,
        cast(rpp as double) as rpp,
        cast(arm as double) as arm_runs,
        cast(dpr as double) as dpr,
        cast(rng_r as double) as rng_r,
        cast(err_r as double) as err_r,
        cast(uzr as double) as uzr,
        cast(uzr_per_150 as double) as uzr_150,
        cast(defense as double) as defense,
        cast(made0 as double) as made0,
        cast(prob0 as double) as prob0,
        cast(made10 as double) as made10,
        cast(prob10 as double) as prob10,
        cast(made40 as double) as made40,
        cast(prob40 as double) as prob40,
        cast(made60 as double) as made60,
        cast(prob60 as double) as prob60,
        cast(made90 as double) as made90,
        cast(prob90 as double) as prob90,
        cast(made100 as double) as made100,
        cast(prob100 as double) as prob100,
        cast(c_strikes as double) as c_strikes,
        cast(c_framing as double) as framing_runs,
        cast(oaa as double) as oaa,
        cast(r_frp as double) as r_frp,
        cast(a_frp as double) as a_frp,
        cast(d_frp as double) as d_frp,
        cast(c_frp as double) as c_frp,
        cast(b_frp as double) as b_frp,
        cast(t_frp as double) as t_frp,
        cast(f_frp as double) as f_frp,
        cast(frp as double) as frp,
        cast(q as double) as q,
        cast(t_inn as double) as t_inn,
        cast(teamid as bigint) as teamid,

        ---------- booleans
        cast(is_postseason as boolean) as is_postseason

    from source

)

select * from renamed
