with

source as (

    select * from {{ source('baseball_reference_war', 'war_batting') }}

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
        nullif(pitcher, '') as pitcher,

        ---------- numerics
        cast(age as bigint) as age,
        cast(year_id as bigint) as season,
        cast(stint_id as bigint) as stint,
        cast(pa as bigint) as pa,
        cast(g as bigint) as g,
        cast(inn as double) as inn,
        cast(runs_bat as double) as bwar_runs_bat,
        cast(runs_br as double) as bwar_runs_br,
        cast(runs_dp as double) as bwar_runs_dp,
        cast(runs_field as double) as bwar_runs_field,
        cast(runs_infield as double) as runs_infield,
        cast(runs_outfield as double) as runs_outfield,
        cast(runs_catcher as double) as runs_catcher,
        cast(runs_good_plays as double) as runs_good_plays,
        cast(runs_defense as double) as runs_defense,
        cast(runs_position as double) as bwar_runs_position,
        cast(runs_position_p as double) as runs_position_p,
        cast(runs_replacement as double) as bwar_runs_replacement,
        cast(runs_above_rep as double) as runs_above_rep,
        cast(runs_above_avg as double) as runs_above_avg,
        cast(runs_above_avg_off as double) as runs_above_avg_off,
        cast(runs_above_avg_def as double) as runs_above_avg_def,
        cast(waa as double) as bwar_waa,
        cast(waa_off as double) as waa_off,
        cast(waa_def as double) as waa_def,
        cast(war as double) as bwar,
        cast(war_def as double) as bwar_def,
        cast(war_off as double) as bwar_off,
        cast(war_rep as double) as bwar_rep,
        cast(salary as double) as salary,
        cast(team_rp_g as double) as team_rp_g,
        cast(opp_rp_g as double) as opp_rp_g,
        cast(opp_rp_pa_rep as double) as opp_rp_pa_rep,
        cast(opp_rp_g_rep as double) as opp_rp_g_rep,
        cast(pyth_exponent as double) as pyth_exponent,
        cast(pyth_exponent_rep as double) as pyth_exponent_rep,
        cast(waa_win_perc as double) as waa_win_perc,
        cast(waa_win_perc_off as double) as waa_win_perc_off,
        cast(waa_win_perc_def as double) as waa_win_perc_def,
        cast(waa_win_perc_rep as double) as waa_win_perc_rep,
        cast(tob_lg as double) as tob_lg,
        cast(tb_lg as double) as tb_lg,
        cast(ops_plus as double) as ops_plus

    from source

)

select * from renamed
