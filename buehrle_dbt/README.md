# buehrle_dbt

The dbt project that turns loader output into the tables dashboards read.

## Run it

```bash
uv run buehrle dbt build                    # run models and tests
uv run buehrle dbt build --select marts     # any dbt arguments work
task dbt -- build                           # same thing through Task
```

`buehrle dbt` uses the in-repo `profiles.yml`, so a fresh clone needs nothing from `~/.dbt`. It follows `BUEHRLE_BACKEND` (`duckdb` default, `ducklake`) and the same `BUEHRLE_DB` and `BUEHRLE_DUCKLAKE_*` settings as the loaders. dbt reads the loader schemas and writes its own schemas into the same database. dbt-duckdb attaches the DuckLake catalog without extra setup.

## Layers

| Layer | Schema | Built as | Contents |
|---|---|---|---|
| staging | `staging` | view | One cleaned model per source table: raw columns renamed to dictionary names, typed, percentages as fractions. |
| seeds | `seeds` | table | Small reference files kept in the repo. `team_ids` maps FanGraphs team IDs to Baseball Reference team codes. |
| intermediate | `intermediate` | view | Joins and the player ID crosswalk. |
| marts | `marts` | table | What dashboards read. |

Staging covers Baseball Reference, Chadwick, FanGraphs, Lahman, MLB Stats API, Retrosheet, and Statcast.

Dashboards read marts only.

## Batting marts

Three marts hold the Baseball Reference "Standard Batting" table, FanGraphs and B-R WAR, and the wider stats listed below:

| Mart | One row per |
|---|---|
| `batting_team_seasons` | player, season, and team |
| `batting_seasons` | player and season. A player with several teams gets a total row (`2TM`, `3TM`, ...) |
| `batting_careers` | player |

They cover regular season rows with at least one plate appearance, including pitchers and the Negro Leagues (1920 to 1948). FanGraphs supplies the counting stats, wOBA, wRC+, and fWAR. Baseball Reference supplies bWAR, OPS+, and league. Total rows add the counting stats and both WAR values, then recompute the rate stats from the totals. OPS+ uses the league totals in `tob_lg` and `tb_lg`. wOBA and wRC+ are weighted averages of the team season values.

Player IDs come from `int_player_crosswalk`, which uses Chadwick first. Chadwick has no FanGraphs ID for Negro League players, so `int_player_crosswalk__negro_leagues` matches them by season, team, and name (tier 1 is the full name, tier 2 is the last name). The match uses both batting and pitching rows. 2,054 players match (2,001 before pitching rows were added). 302 FanGraphs Negro League players have no match, so they have no bWAR, OPS+, or ERA+. `negro_leagues_unmatched` warns when that count is above 302.

## Pitching marts

Three marts hold the Baseball Reference "Standard Pitching" table, FanGraphs and B-R WAR, and the wider stats listed below. They follow the batting marts and use the same player IDs:

| Mart | One row per |
|---|---|
| `pitching_team_seasons` | player, season, and team |
| `pitching_seasons` | player and season. A player with several teams gets a total row (`2TM`, `3TM`, ...) |
| `pitching_careers` | player |

FanGraphs supplies the counting stats and FIP. B-R supplies bWAR, league, and ERA+. Total rows add outs, not `ip`, because `ip` uses .1 and .2 for thirds of an inning. They recompute rate stats from the totals. ERA+ is `100 * er_lg / er`, and FIP is the average of season FIP weighted by innings. The formulas are in `macros/pitching_totals.sql`.

`seeds/team_ids.csv` is a copy of `data/team_ids.csv`. The source file stops at 2025, so the 2026 rows copy 2025. If a team changes its name, code, or league, edit that row by hand in both files.

## Wider stats

The six marts also carry value (FanGraphs and B-R), win probability, batted ball, plate discipline, Statcast, pitch model, league-adjusted, rules (pitch clock and ball-strike challenges), position, and award columns. Each column's definition is in its model YAML file.

Total rows follow these rules, set per column in `macros/batting_columns.sql` and `macros/pitching_columns.sql` and applied by `macros/column_totals.sql`:

- Counts and run values add up.
- Rates are recomputed from counts, or averaged by their denominator (pitches, batted balls, innings, and so on).
- EV90, Spd, Stuff+, Location+, and Pitching+ cannot be rebuilt, so career and multi-team rows are blank.
- SIERA, tERA, xERA, and kwERA totals are averaged by innings, so they are approximate.

Coverage starts in 2002 for batted balls and plate discipline, 1974 for win probability, 2015 for Statcast, 2020 for Stuff+ and PitchingBot, and 2023 for bat tracking.

## Pitch type marts

| Mart | One row per |
|---|---|
| `batting_pitch_types`, `pitching_pitch_types` | player, season, tracking system, and pitch type |
| `batting_career_pitch_types`, `pitching_career_pitch_types` | player, tracking system, and pitch type |

Teams are combined. The tracking systems are `sports_info`, `pitchfx`, `pitch_info`, and, for pitchers, `pitch_models`.

- In `pitchfx`, SL includes SLO and ST, and CU includes CUO and CV. Leave those four out when adding usage.
- `sports_info` XX can overlap the named pitches.
- `pitch_info` covers only part of the pitches in 2007-2008.

## Lahman columns

Pos, Awards, and GF come from Lahman, which ends at 2025. Pos follows the Baseball Reference format but does not always match it, mostly on the `*` mark.

Not included: fielding tables, cWPA, XBT%, inherited runners, salary, postseason rows, and "162 Game Avg" values.

## Column names and descriptions

Column names and descriptions follow `docs/data_dictionary/stats.yml`. Staging models and their YAML files are edited by hand. Each model has its own YAML file next to its SQL.

## Before the first build

FanGraphs data loaded before `FangraphsNamingConvention` was wired into the loader has the wrong column names (`bbx`, `w_r_cx`). Reload it with `uv run buehrle load fangraphs --full-history --full-refresh` before building. Staging fails with a "column not found" error otherwise.

