with

source as (

    select * from {{ source('baseball_reference_war', 'war_pitching') }}

),

renamed as (

    select

        ---------- ids
        cast(mlb_id as varchar) as mlbam_id,
        nullif(player_id, '') as bbref_id,

        ---------- strings
        nullif(name_common, '') as player_name,
        nullif(team_id, '') as team,
        nullif(lg_id, '') as league,

        ---------- numerics
        cast(age as bigint) as age,
        cast(year_id as bigint) as season,
        cast(stint_id as bigint) as stint,
        cast(g as bigint) as g,
        cast(gs as bigint) as gs,
        cast(i_pouts as bigint) as i_pouts,
        cast(ra as bigint) as ra,
        cast(x_ra as double) as x_ra,
        cast(x_ra_sprp_adj as double) as x_ra_sprp_adj,
        cast(x_ra_def_pitcher as double) as x_ra_def_pitcher,
        cast(ppf as bigint) as ppf,
        cast(x_ra_final as double) as x_ra_final,
        cast(bip as bigint) as bip,
        cast(bip_perc as double) as bip_perc,
        cast(rs_def_total as double) as rs_def_total,
        cast(runs_above_avg as double) as runs_above_avg,
        cast(runs_above_avg_adj as double) as runs_above_avg_adj,
        cast(runs_above_rep as double) as runs_above_rep,
        cast(rp_o_replacement as double) as rp_o_replacement,
        cast(gr_leverage_index_avg as double) as gr_leverage_index_avg,
        cast(war as double) as bwar,
        cast(team_rp_g as double) as team_rp_g,
        cast(opp_rp_g as double) as opp_rp_g,
        cast(pyth_exponent as double) as pyth_exponent,
        cast(waa_win_perc as double) as waa_win_perc,
        cast(waa as double) as bwar_waa,
        cast(waa_adj as double) as waa_adj,
        cast(opp_rp_g_rep as double) as opp_rp_g_rep,
        cast(pyth_exponent_rep as double) as pyth_exponent_rep,
        cast(waa_win_perc_rep as double) as waa_win_perc_rep,
        cast(war_rep as double) as bwar_rep,
        cast(era_plus as double) as era_plus,
        cast(er_lg as double) as er_lg,
        cast(salary as double) as salary,
        cast(i_pouts_start as double) as i_pouts_start,
        cast(i_pouts_relief as double) as i_pouts_relief,
        cast(ppf_custom as double) as ppf_custom,
        cast(x_ra_extras_adj as double) as x_ra_extras_adj

    from source

)

select * from renamed
