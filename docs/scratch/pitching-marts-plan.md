# Plan: pitching marts based on the B-R standard pitching table

This plan is written in ASD-STE100 Simplified Technical English.
It follows `docs/scratch/batting-marts-plan.md`. Read that plan first. This plan lists only what is the same and what is different.

## 1. Purpose

Make dbt models that show the same data as the Baseball-Reference (B-R) "Standard Pitching" table.
An example is the table on the Mark Buehrle page: https://www.baseball-reference.com/players/b/buehrma01.shtml

The models also show FanGraphs WAR (fWAR) next to B-R WAR (bWAR).

## 2. Decisions

- Use the DuckLake backend only. Set `BUEHRLE_BACKEND=ducklake` for all loads, queries, and dbt runs.
- Make three marts: one for team seasons, one for seasons, and one for careers.
- Include all players who pitched. Include a pitcher with 0 IP who faced a batter, as B-R does.
- Do not include rows where `ip` is 0 and `tbf` is 0 or empty.
- Include the Negro Leagues (1920 to 1948). Use the crosswalk from the batting plan (section 5.1 there), with the change in section 6 of this plan.
- Include regular season data only.
- Use FanGraphs as the base for counting stats.
- Get bWAR, ERA+, and league from B-R.
- Use FIP from FanGraphs.
- Do not include the B-R columns "Pos" and "Awards" in this version.
- Do not include the B-R column "GF" (games finished) in this version. No source in DuckLake has it for recent seasons.
- Reuse these models from the batting plan with no change: `team_ids`, `int_player_crosswalk`.

## 3. Facts about the source data

These facts come from the DuckLake data.

- FanGraphs pitching (`fangraphs.pitching`) has one row for each player, season, team, and leg.
  The leg is `REG` for the regular season.
- FanGraphs has no row for the season total of a player who changed teams in a season.
- The B-R WAR file (`baseball_reference_war.war_pitching`) has one row for each player, season, and stint.
  No player, season, and team has more than one row. The batting plan says that a team can appear twice for a player in one season. Add the stints together in all cases, so the model does not break if this changes.
- The B-R WAR file has bWAR, `era_plus`, `er_lg`, `i_pouts`, `ppf`, and league.
  It does not have hits, earned runs, home runs, or other counting stats.
- `er_lg` is the league earned runs for the innings of the pitcher, with the park adjustment.
  The formula `100 * er_lg / er` gives the B-R `era_plus` exactly.
  We tested this for Mark Buehrle, 2000 to 2004.
- FanGraphs stores `ip` in baseball notation. The value 221.1 means 221 and 1/3 innings.
  The decimal part is outs (.1 or .2), not tenths. Do not add `ip` values directly.
- Since 1920, 853 FanGraphs rows have no `tbf`. No row has an empty `ip`.
- The team code differences in the batting plan (section 3) also apply to pitching.
- The Lahman `pitching` table has GF. This plan does not use it.

## 4. Formulas for total rows

A total row is a row for a full season with more than one team, or a row for a full career.
Add the counting stats and both WAR values. Then calculate the rate stats from the totals.

First, convert `ip` to outs for each row: `outs = floor(ip) * 3 + round((ip - floor(ip)) * 10)`.
Add the outs. Then `true_ip` is `outs / 3`.

| Column | Formula | Result |
|---|---|---|
| `ip` | `floor(outs / 3) + (outs % 3) / 10` | Exact |
| `win_pct` | `w / (w + l)` | Exact |
| `era` | `9 * er / true_ip` | Exact |
| `whip` | `(bb + h) / true_ip` | Exact |
| `h_9` | `9 * h / true_ip` | Exact |
| `hr_9` | `9 * hr / true_ip` | Exact |
| `bb_9` | `9 * bb / true_ip` | Exact |
| `k_9` | `9 * so / true_ip` | Exact |
| `k_bb` | `so / bb` | Exact |
| `era_plus` | `100 * sum(er_lg) / sum(er)` | Exact |
| `fip` | Average of season `fip`, weighted by `true_ip` | Exact (to test) |

Why the `fip` formula is exact: FIP is `(13 * hr + 3 * (bb + hbp) - 2 * so) / true_ip + constant`.
The constant is different for each season. An average weighted by `true_ip` gives the same value as FIP calculated from the totals, with the constants averaged by innings.

Test the formulas as follows:

- The `era_plus` formula gives the B-R value for each team season that we test.
- The `fip` formula gives the FanGraphs career FIP for 100 pitchers. If the maximum error is more than .005, change the plan.
- Set `era_plus` to empty if any row in the total has no `er_lg`. Do not give a partial sum.

## 5. Models

| Model | Layer | Grain | Contents |
|---|---|---|---|
| `team_ids` | seed | One team season | No change |
| `int_player_crosswalk__negro_leagues` | intermediate | One FanGraphs Negro League player | Change as in section 6 |
| `int_player_crosswalk` | intermediate | One player | No change |
| `int_pitching__fangraphs_team_seasons` | intermediate | One player, season, and team | FanGraphs regular season rows with B-R team codes. See section 5.1 |
| `int_pitching__bref_team_seasons` | intermediate | One player, season, and team | B-R stints added together. Includes `bwar`, `er_lg`, and `league` |
| `pitching_team_seasons` | mart | One player, season, and team | All columns in section 7 |
| `pitching_seasons` | mart | One player and season | All columns in section 7, with totals for players with more than one team |
| `pitching_careers` | mart | One player | All columns in section 7, with career totals |

The macro file `macros/pitching_totals.sql` holds the total formulas for `pitching_seasons` and `pitching_careers`, as `macros/batting_totals.sql` does for batting.

### 5.1 FanGraphs team seasons

- Use only rows where `leg` is `REG` and (`ip` is more than 0 or `tbf` is more than 0).
- Two FanGraphs teams can have one B-R team code in a season. Add these rows together, and calculate the rate stats again with the formulas in section 4.
  For a group of one row, keep the FanGraphs value.
- Add `outs` (from `ip`) to this model. The mart models use it for the totals.

## 6. Change to the Negro League crosswalk

The batting plan matches players on batting rows only. A Negro League pitcher who never batted has no match.

Change `int_player_crosswalk__negro_leagues` as follows:

1. For FanGraphs, use rows from both `fangraphs.batting` and `fangraphs.pitching` (same filters as the batting plan).
2. For B-R, use rows from both `war_batting` and `war_pitching` (same league list).
3. Keep all other rules the same.
4. Before and after the change, count the matched players. Write the two counts in the pull request.
5. Run the tests of the batting plan again. The test for Josh Gibson must still pass.
6. The warning for unmatched players (batting plan, section 8) must count players from both tables. Set the limit to the new count of players with no match. Do not leave it at 258.

## 7. Mart columns

All marts have these columns:

- IDs: `fangraphs_id`, `chadwick_person_key`, `bbref_id`, `mlbam_id`, `retro_id`, `player_name`
- Counting stats: `w`, `l`, `g`, `gs`, `cg`, `sho`, `sv`, `ip`, `h`, `r`, `er`, `hr`, `bb`, `ibb`, `so`, `hbp`, `bk`, `wp`, `tbf`
- Rate stats: `win_pct`, `era`, `era_plus`, `fip`, `whip`, `h_9`, `hr_9`, `bb_9`, `k_9`, `k_bb`
- WAR: `bwar`, `fwar`

Each mart also has these columns:

- `pitching_team_seasons`: `season`, `age`, `team`, `league`. Also `er_lg` and `outs`, which the season and career marts use.
- `pitching_seasons`: `season`, `age`, `team`, `league`, `team_count`.
  For a player with more than one team, `team` is `2TM`, `3TM`, and so on. This is the same as B-R.
  For a player with teams in more than one league, `league` is `MLB`.
- `pitching_careers`: `first_season`, `last_season`, `season_count`

Add each new column to `docs/data_dictionary/stats.yml` before you add it to a model.
These columns do not have an entry now: `win_pct`, `bk`, `wp`, `er_lg`, `outs`.
The columns `team_count`, `first_season`, `last_season`, and `season_count` already have entries from the batting work.
Check the entries for `ip`, `r`, `er`, `tbf`, `k_bb`, and `fip`. Make sure that their `roles` include `pitching` and that their `sources` list the pitching tables.

## 8. Procedure

1. Set `BUEHRLE_BACKEND=ducklake` in the shell.
2. Add the missing columns to `docs/data_dictionary/stats.yml`.
3. Run `uv run python docs/data_dictionary/build.py` to make sure that the dictionary is valid.
4. Change `int_player_crosswalk__negro_leagues` as in section 6.
5. Write `int_pitching__fangraphs_team_seasons`. Use section 5.1.
6. Write `int_pitching__bref_team_seasons`. Add the stints for each player, season, and team.
7. Write `pitching_team_seasons`. Join the two intermediate models on `bbref_id`, `season`, and `team`.
   Calculate `era_plus` as `100 * er_lg / er`.
8. Write `macros/pitching_totals.sql` with the formulas in section 4.
9. Write `pitching_seasons` from `pitching_team_seasons`.
10. Write `pitching_careers` from `pitching_team_seasons`.
11. Write a YAML file for each model. Put it next to the SQL file.
12. Add the tests in section 9.
13. Run `uv run buehrle dbt build`.
14. Compare the results with the B-R and FanGraphs web sites for the players in section 9.
15. Update `buehrle_dbt/README.md`.

## 9. Tests

- Each mart has a unique key:
  - `pitching_team_seasons`: `fangraphs_id`, `season`, `team`
  - `pitching_seasons`: `fangraphs_id`, `season`
  - `pitching_careers`: `fangraphs_id`
- For each player and season, the sums of `tbf`, `outs`, and `bwar` in `pitching_team_seasons` are equal to the values in `pitching_seasons`.
- These values are correct:
  - Mark Buehrle, 2001: `ip` is 221.1. `era_plus` is 140.
  - A pitcher who changed teams in one season (choose one with the B-R page open): the totals agree with B-R and FanGraphs.
  - Mark Buehrle, career: `era_plus` and `ip` agree with the B-R page.
- A pitcher with an `ip` that ends in .1 or .2 has the correct total in `pitching_seasons`. Use a player with two teams in one season.
- Josh Gibson and the other tests of the batting plan, section 8, still pass after the change in section 6.
- Give a warning if a FanGraphs row since 1920 has no B-R row.
- Give a warning if more players than the limit in section 6, step 6, have no match.

## 10. Open items

- Find a source for GF (games finished). The Lahman `pitching` table has it, but it has its own player IDs and stops at the last Lahman release.
- Decide if `pitching_careers` shows the B-R "162 Game Avg" values.
- Decide if a pitcher who also bats should have a link between the batting and pitching marts. One option is a view that joins `batting_seasons` and `pitching_seasons` on `fangraphs_id` and `season`.
- Find the cause of the 853 FanGraphs rows without `tbf` since 1920.

## 11. Not in this version

- The B-R "Pos", "Awards", and "GF" columns.
- Postseason rows.
- A pull request or other report to Chadwick.
