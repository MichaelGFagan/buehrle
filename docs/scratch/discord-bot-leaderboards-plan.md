# Plan: Leaderboards for the Discord bot

This plan is written in ASD-STE100 Simplified Technical English.

## 1. Purpose

Add a command that shows the top players for a stat.

## 2. Requirements

- The user selects all-time totals, single seasons, one particular year, or a range of years.
- The user selects the size of the list. The maximum is 25.
- Build the metrics in dbt, if the bot can use them.
- The user can type an alias for a stat, for example "home runs", "homers", or "hr".

## 3. Command

`/leaders <stat> [mode] [from_year] [to_year] [limit]`

| Option | Values | Default |
|---|---|---|
| `stat` | A stat name or an alias | None. You must give it |
| `mode` | `total` or `single season` | `total` |
| `from_year` | A year | The first year in the data |
| `to_year` | A year | The last year in the data |
| `limit` | 1 to 25 | 10 |

`total` adds the seasons of each player. `single season` ranks each player-season separately.

| The user wants | Options |
|---|---|
| All-time leaders | `stat` only |
| Best single seasons of all time | `mode: single season` |
| Leaders in 1998 | `from_year: 1998`, `to_year: 1998` |
| Leaders from 1990 to 1999 | `from_year: 1990`, `to_year: 1999` |

- If the user gives `from_year` only, use that year only.
- Each row shows the rank, the player name, the years, and the value.
  For a rate stat, the row also shows PA or IP.
- Players with equal values get the same rank.
- A list of 25 rows fits in one message.

## 4. Stats

| Group | Stats | Order |
|---|---|---|
| Batting, counting | G, PA, AB, R, H, 2B, 3B, HR, RBI, SB, BB, SO, TB, bWAR, fWAR | Highest first |
| Batting, rate | AVG, OBP, SLG, OPS, OPS+, wOBA, wRC+ | Highest first |
| Pitching, counting | W, L, G, GS, CG, SHO, SV, IP, SO, bWAR, fWAR | Highest first |
| Pitching, rate | ERA, FIP, WHIP, BB/9, H/9, HR/9 | Lowest first |
| Pitching, rate | ERA+, SO/9, SO/BB, W-L% | Highest first |

## 5. Aliases

- Discord autocomplete shows matching stats while the user types:
  https://discordpy.readthedocs.io/en/stable/interactions/api.html
- "homers" shows "Home runs (batting)".
- Some stats exist for batting and pitching, for example HR, SO, BB, and WAR.
  A plain alias means the more common one: "hr" is batting, "wins" is pitching.
  The other one has a longer name, for example "home runs allowed".
- Keep the label, the aliases, the order, and the number format of each stat in dbt,
  in the `meta` field of the metric. Then there is one source for this data.

## 6. Minimums for rate stats

Without a minimum, a player with one hit in one at-bat leads AVG.

| Case | Batting | Pitching |
|---|---|---|
| One season | 3.1 PA for each team game | 1 IP for each team game |
| Range of years | Sum of the season minimums in the range, with a limit (see below) | Same |
| All-time | 3,000 PA | 1,000 IP |

- The one-season rule is the MLB rule:
  https://www.mlb.com/glossary/standard-stats/rate-stats-qualifiers
- The all-time values and the range rule are proposals. For a range, use the sum of the season
  minimums, but not more than the all-time value.
- Calculate team games from the data: the sum of wins and losses of the pitchers of each team
  in each season. This includes the current season and the Negro Leagues.
  `stg_lahman__teams` ends at 2025, so do not use it.
- Show the minimum below the list.

## 7. dbt

### 7.1 Metric tool

- Use dbt v1 (1.12.8 or later) and MetricFlow. The upgrade is done. Do not use dbt v2 for now.
- Write the semantic models and metrics in the dbt YAML files, in the format for dbt 1.12:
  https://docs.getdbt.com/docs/build/latest-metrics-spec
- MetricFlow runs locally, in the bot. The bot gets the SQL from MetricFlow and runs it on its
  read-only connection.
- The hosted dbt Semantic Layer (APIs and integrations) needs a paid dbt account. The bot does not
  need it. The same YAML files work with it, if we get an account later:
  https://docs.getdbt.com/docs/build/metricflow-commands

The MetricFlow test passed on the local DuckLake data:

| Check | Result |
|---|---|
| HR, AVG, and ERA+ all-time, HR 1990 to 1999, HR in a single season | The top 5 are the same as in the marts |
| Time to make the SQL | 0.1 seconds or less |
| Time to start MetricFlow | 5.4 seconds |
| Minimum for a rate stat, as a filter | It works (3,000 PA and 1,000 IP) |

- Start MetricFlow one time, when the bot starts. Do not start it for each command.
- MetricFlow reads `target/semantic_manifest.json`. Run `buehrle dbt parse` before the bot starts,
  and restart the bot after a change to the metrics.
- The test used MetricFlow Python classes, not a documented API. An upgrade can break them.
  Keep this code in one file and test it.

### 7.2 Models

- `marts.team_games`: one row for each season and team, with the number of games.
- Semantic models on the marts. The season marts do not have the league totals for OPS+ and ERA+
  (`tob_lg`, `tb_lg`, `er_lg`). The team season marts have them. Add them to the season marts.
- If a season has no league totals, the marts give no OPS+ or ERA+ for the career.
  The metrics must do the same, not give a partial value.
- Each semantic model needs a date column. Make it from `season`: `make_date(season, 1, 1)`.
- A time spine model, which MetricFlow needs.
- One metric for each stat in section 4.
- Calculate rate stats from totals, not as an average of season rates.
  Use the same formulas as `macros/batting_totals.sql` and `macros/pitching_totals.sql`.
- Calculate IP from `outs`.

## 8. Steps

1. Done: upgrade dbt and do the MetricFlow test (section 7.1).
2. Build `team_games` and check the values for 1943, 2020, and the current season.
3. Define the metrics and the aliases.
4. Add the leaderboard query to `discord_bot/queries.py`.
5. Add the table format and the `/leaders` command.
6. Add tests: each mode, the year options, the limit, equal values, minimums, and aliases.

## 9. Open items

- Are the minimums in section 6 correct for you?
- Include the Negro Leagues in the lists? The proposal is yes.
- Filters for league or team are not in this version.
