# Plan: batting marts based on the B-R standard batting table

This plan is written in ASD-STE100 Simplified Technical English.

## 1. Purpose

Make dbt models that show the same data as the Baseball-Reference (B-R) "Standard Batting" table.
An example is the table on the Mike Trout page: https://www.baseball-reference.com/players/t/troutmi01.shtml

The models also show FanGraphs WAR (fWAR) next to B-R WAR (bWAR).

## 2. Decisions

- Use the DuckLake backend only. Set `BUEHRLE_BACKEND=ducklake` for all loads, queries, and dbt runs.
- Make three marts: one for team seasons, one for seasons, and one for careers.
- Include all players who batted. This includes pitchers.
- Do not include rows where `pa` is 0. These rows are for pitchers who did not bat.
- Include the Negro Leagues (1920 to 1948).
  Make a crosswalk in dbt to connect the FanGraphs and B-R IDs for these players (section 5.1).
  Do not send the crosswalk to Chadwick. Chadwick does not accept pull requests.
- Include regular season data only.
- Use FanGraphs as the base for counting stats.
- Get bWAR, OPS+, and league from B-R.
- Use wOBA and wRC+ from FanGraphs. They replace the B-R columns rOBA and Rbat+.
- Do not include the B-R columns "Pos" and "Awards" in this version.
- Start with no intermediate models and no marts. The old models are deleted.

## 3. Facts about the source data

These facts come from the DuckLake data and from the live web sites.

- FanGraphs batting (`fangraphs.batting`) has one row for each player, season, team, and leg.
  The leg is `REG` for the regular season.
- FanGraphs has no row for the season total of a player who changed teams in a season.
- The B-R WAR file (`baseball_reference_war.war_batting`) has one row for each player, season, and stint.
  It has bWAR, OPS+, league, `tob_lg`, and `tb_lg`. It does not have hits, home runs, or other counting stats.
- A player can have two stints with the same team in one season.
  This occurs when a team trades a player and gets him back in the same season.
- Most team codes in the two sources are the same. Since 1920, these FanGraphs codes are different from B-R:
  - `WAS` (1920 to 1971)
  - `MIL` (1953 to 1965)
  - `SEA` (1969)
  - Some Negro League teams
- The file `data/team_ids.csv` has the FanGraphs team ID and the B-R team code for each team season.
  The file stops at 2025.
- Since 1920, 9,094 FanGraphs rows do not match a B-R row on `mlbam_id` and season:
  - 8,251 rows are for Negro League players. FanGraphs has no MLBAM ID for these players.
  - 841 rows are for 2026 players with 0 PA. The B-R file for 2026 does not include these players.
  - 2 rows are for Bugs Morris in 1921. FanGraphs has no MLBAM ID for him.
- Chadwick has no FanGraphs ID for Negro League players.
  None of the 2,292 FanGraphs Negro League player IDs is in Chadwick.
  The current Chadwick file on GitHub (2026-12-02) has the same problem.
- FanGraphs added Negro League data in February 2023. B-R added it in June 2021.
  Both sites use data from the Seamheads Negro Leagues Database.
- The two sites can show different values for the same season.
  Example: Josh Gibson, 1933. FanGraphs shows 258 PA. B-R shows 277 PA.
- For Negro League teams, the team codes in FanGraphs and B-R are the same.
- The B-R WAR file has an MLBAM ID for most Negro League players. Josh Gibson is one exception.

## 4. Formulas for total rows

A total row is a row for a full season with more than one team, or a row for a full career.
Add the counting stats and both WAR values. Then calculate the rate stats from the totals.

| Column | Formula | Result |
|---|---|---|
| `tb` | `h + doubles + 2 * triples + 3 * hr` | Exact |
| `avg` | `h / ab` | Exact |
| `obp` | `(h + bb + hbp) / (ab + bb + hbp + sf)` | Exact |
| `slg` | `tb / ab` | Exact |
| `ops` | `obp + slg` | Exact |
| `ops_plus` | `100 * ((h + bb + hbp) / sum(tob_lg) + tb / sum(tb_lg) - 1)` | Exact |
| `woba` | Average of season `woba`, weighted by `ab + bb - ibb + sf + hbp` | Exact |
| `wrc_plus` | Average of season `wrc_plus`, weighted by `pa` | Exact |

We tested the formulas as follows:

- The `ops_plus` formula gives the B-R career OPS+ for Mike Trout (166.3175878198).
  It also gives the B-R OPS+ for each team season that we tested.
- The `woba` and `wrc_plus` formulas give the FanGraphs values for 600 player totals.
  The totals are for 2012 to 2016, 2017 to 2026, and 2022 with teams combined.
- A `woba` average weighted by `pa` is not exact. The maximum error was .0006.

## 5. Models

| Model | Layer | Grain | Contents |
|---|---|---|---|
| `team_ids` | seed | One team season | The FanGraphs team ID and the B-R team code, from `data/team_ids.csv` |
| `int_player_crosswalk__negro_leagues` | intermediate | One FanGraphs Negro League player | The B-R ID and MLBAM ID that match the FanGraphs ID. See section 5.1 |
| `int_player_crosswalk` | intermediate | One player | The FanGraphs, B-R, and MLBAM player IDs, from Chadwick and `int_player_crosswalk__negro_leagues` |
| `int_batting__fangraphs_team_seasons` | intermediate | One player, season, and team | FanGraphs regular season rows with B-R team codes |
| `int_batting__bref_team_seasons` | intermediate | One player, season, and team | B-R stints added together. Includes `bwar`, `tob_lg`, `tb_lg`, and `league` |
| `batting_team_seasons` | mart | One player, season, and team | All columns in section 6 |
| `batting_seasons` | mart | One player and season | All columns in section 6, with totals for players with more than one team |
| `batting_careers` | mart | One player | All columns in section 6, with career totals |

### 5.1 Negro League crosswalk

`int_player_crosswalk__negro_leagues` matches FanGraphs players to B-R players.
It uses only data that is in DuckLake now.

Use these rules:

1. Use the FanGraphs rows where `mlbam_id` is empty and the season is 1920 to 1948.
2. Use the B-R rows where the league is `NNL`, `ECL`, `ANL`, `EWL`, `NSL`, `NN2`, or `NAL`.
3. Make a candidate pair when a FanGraphs player and a B-R player have a row for the same season and team.
4. Tier 1: The full names are the same. Ignore case and accents.
   The pair must be the only tier 1 pair for the FanGraphs player and for the B-R player.
5. Tier 2: The last names are the same, but the full names are different.
   The FanGraphs player must have no tier 1 candidate.
   The B-R player must have no tier 1 match.
   The pair must be the only tier 2 pair for the FanGraphs player and for the B-R player.
6. Do not match the other players.
7. Get the MLBAM ID from the `mlb_id` column of the B-R WAR file.
8. Keep the tier in a column named `match_tier`.

A test of these rules in DuckLake gave these results:

| Result | Count |
|---|---|
| FanGraphs Negro League players | 2,292 |
| Tier 1 matches | 1,665 |
| Tier 2 matches | 369 |
| No match | 258 |
| FanGraphs rows with a match | 7,689 of 8,253 (93%) |
| FanGraphs PA with a match | 94% |

The tier 2 count does not apply rule 5 fully. The final count can be a small number lower.

Many players with no match have the first name "(Unknown)" in FanGraphs.
Other players with no match have more than one candidate with the same last name.

## 6. Mart columns

All marts have these columns:

- IDs: `fangraphs_id`, `bbref_id`, `mlbam_id`, `player_name`
- Counting stats: `g`, `pa`, `ab`, `r`, `h`, `doubles`, `triples`, `hr`, `rbi`, `sb`, `cs`, `bb`, `so`, `tb`, `gdp`, `hbp`, `sh`, `sf`, `ibb`
- Rate stats: `avg`, `obp`, `slg`, `ops`, `ops_plus`, `woba`, `wrc_plus`
- WAR: `bwar`, `fwar`

Each mart also has these columns:

- `batting_team_seasons`: `season`, `age`, `team`, `league`
- `batting_seasons`: `season`, `age`, `team`, `league`, `team_count`.
  For a player with more than one team, `team` is `2TM`, `3TM`, and so on. This is the same as B-R.
- `batting_careers`: `first_season`, `last_season`, `season_count`

Add each new column to `docs/data_dictionary/stats.yml` before you add it to a model.
These columns do not have an entry now: `tb`, `team_count`, `tob_lg`, `tb_lg`, `first_season`, `last_season`, `season_count`.

## 7. Procedure

1. Set `BUEHRLE_BACKEND=ducklake` in the shell.
2. Add rows for 2026 to `data/team_ids.csv`:
   1. Copy the 30 rows where `yearID` is 2025.
   2. In each copy, change `yearID` to 2026. Do not change the other columns.
   3. Add the copies to the end of the file.
   4. Make sure that each FanGraphs team ID and team code for 2026 is the same as in 2025.
      Do this check in `fangraphs.batting` (`teamid` and `team_name_abb`).
      For 2026, this check is complete. The 30 teams are the same in 2025 and 2026.
   5. Make sure that each B-R team code and league for 2026 is the same as in 2025.
      Do this check in `baseball_reference_war.war_batting` (`team_id` and `lg_id`).
      For 2026, this check is complete. The 30 teams are the same in 2025 and 2026.
   6. If a team changes its name, code, or league in a future season, change that row by hand.
3. Copy `data/team_ids.csv` to `buehrle_dbt/seeds/team_ids.csv`. Add a YAML file for the seed.
4. Add the missing columns to `docs/data_dictionary/stats.yml`.
5. Run `uv run python docs/data_dictionary/build.py` to make sure that the dictionary is valid.
6. Write `int_player_crosswalk__negro_leagues`. Use the rules in section 5.1.
7. Write `int_player_crosswalk`. Use Chadwick first.
   Use `int_player_crosswalk__negro_leagues` only when Chadwick has no FanGraphs ID for the B-R player.
8. Write `int_batting__fangraphs_team_seasons`. Use only rows where `leg` is `REG` and `pa` is more than 0.
9. Write `int_batting__bref_team_seasons`. Add the stints for each player, season, and team.
10. Write `batting_team_seasons`. Join the two intermediate models on `bbref_id`, `season`, and `team`.
11. Write `batting_seasons` from `batting_team_seasons`. Use the formulas in section 4.
12. Write `batting_careers` from `batting_team_seasons`. Use the formulas in section 4.
13. Write a YAML file for each model. Put it next to the SQL file.
14. Add the tests in section 8.
15. Run `uv run buehrle dbt build`.
16. Compare the results with the B-R and FanGraphs web sites for the players in section 8.
17. Update `buehrle_dbt/README.md`.

## 8. Tests

- Each mart has a unique key:
  - `batting_team_seasons`: `fangraphs_id`, `season`, `team`
  - `batting_seasons`: `fangraphs_id`, `season`
  - `batting_careers`: `fangraphs_id`
- For each player and season, the sum of `pa` and `bwar` in `batting_team_seasons` is equal to the value in `batting_seasons`.
- These values are correct:
  - Mike Trout, 2012: `pa` is 639. `bwar` is 10.5.
  - Juan Soto, 2022, WSN and SDP: the totals agree with B-R and FanGraphs.
  - Mike Trout, career: `ops_plus` is 166. `pa` is 7,837 or more.
- In `int_player_crosswalk__negro_leagues`, each `fangraphs_id` and each `bbref_id` occurs one time only.
- In `int_player_crosswalk`, each `fangraphs_id` and each `bbref_id` occurs one time only.
- Josh Gibson (`gibsojo99`) has a match in `int_player_crosswalk__negro_leagues`.
- Give a warning if a FanGraphs row since 1920 has no B-R row.
- Give a warning if more than 258 FanGraphs Negro League players have no match.

## 9. Open items

- Decide if `batting_careers` shows the B-R "162 Game Avg" values.
  The formula is the career total multiplied by 162, divided by career games.
- Decide how to match the 258 FanGraphs Negro League players that have no match.
  A seed file with matches made by hand is one possible method.
- Get the MLBAM IDs that are not in the B-R WAR file. Josh Gibson is an example.
  The MLB Stats API has his MLBAM ID (492568). A new loader is necessary to get these IDs.
- Find the cause of the Lahman test data in `data/buehrle-raw.duckdb`.
  A test possibly wrote to this file. DuckLake is not affected.

## 10. Not in this version

- The B-R "Pos" and "Awards" columns.
- Postseason rows.
- A pull request or other report to Chadwick.
