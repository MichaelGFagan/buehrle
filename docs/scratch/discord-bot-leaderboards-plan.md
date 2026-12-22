# Plan: Leaderboards for the Discord bot

This plan is written in ASD-STE100 Simplified Technical English.

## 1. Purpose

Add a command that shows the top players for a stat.

## 2. Requirements

- The user selects all-time totals, single seasons, one particular year, or a range of years.
- The user selects the size of the list. The maximum is 25.
- Build the metrics in dbt, if the bot can use them.
- The user can type an alias for a stat, for example "home runs", "homers", or "hr".
- Include the Negro Leagues.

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
  A plain alias for one of these always means batting: "hr", "strikeouts", "walks", "war".
  The pitching stat has a longer name, for example "home runs allowed" or "pitching war".
- An alias for a pitching stat only, for example "wins", means pitching.
- Keep the label, the aliases, the order, and the number format of each stat in dbt,
  in the `meta` field of the metric. Then there is one source for this data.

## 6. Minimums for rate stats

Without a minimum, a player with one hit in one at-bat leads AVG.

| Case | Batting | Pitching | Source |
|---|---|---|---|
| One season | 3.1 PA for each league game | 1 IP for each league game | MLB |
| Range of years | Sum of the one-season minimums, but not more than 3,000 PA | Sum of the one-season minimums, but not more than 1,000 IP | MLB, with a limit |
| All-time | 3,000 PA | 1,000 IP | Baseball-Reference |
| All-time, Negro Leagues exception | 1,800 AB in the Negro Leagues | 600 IP in the Negro Leagues | MLB |
| All-time, W-L% | - | 100 decisions | Baseball-Reference |

Sources:

- MLB: https://www.mlb.com/glossary/standard-stats/rate-stats-qualifiers
- Baseball-Reference: https://www.baseball-reference.com/leaders/batting_avg_career.shtml

Rules:

- Round the PA minimum to the nearest whole number. For 162 games, it is 502 PA.
- Use the MLB rule for all seasons. Before 1957, the leagues used different rules. Do not use them.
- Do not add hitless at-bats for players below the minimum (MLB Rule 9.22).
- Examples for a range: 2023 to 2025 is 3 x 502 = 1,506 PA. For 1990 to 1999, the sum is more than
  3,000 PA, so the minimum is 3,000 PA.
- For the all-time lists, a player must reach the Baseball-Reference minimum or the Negro Leagues
  exception. Count only the AB or IP from the Negro Leagues for the exception.
  The leagues are NNL, NN2, NAL, ECL, ANL, EWL, and NSL.
- With the exception, Josh Gibson (2,490 PA, 2,155 AB) is first in all-time AVG (.374).
- The exception does not apply to W-L%. The minimum is 100 decisions for all players.
- The exception also applies to a range, if the minimum for the range is at the limit
  (3,000 PA or 1,000 IP). Then a range of all years gives the same list as all-time.

League games:

- Negro Leagues: use the games in the MLB table (link above), one value for each league and season.
  Do not calculate them from the marts. The marts have fewer games, for example a median of 41 for
  NN2 in 1943. The MLB value is 47.
- Other leagues: use the median of the team games in that league and season. Team games are the sum
  of the wins and losses of the team's pitchers. The median is 162 for 2025, 60 for 2020, and 114 for 1994.
- In 2026, some pitchers have no league in the marts. Get the league from the team, not from the row.
  If not, the median for 2026 is too low (148 for the AL).
- `stg_lahman__teams` ends at 2025, so do not use it.
- For a range, use the games of the league that the player played in, for each season.
  For a season that the player did not play in, use the AL and NL games.
- If a player played in more than one league in a season, the player must reach the minimum of one
  of the leagues, with the PA or IP for that league. If not, the player's total for the season must
  reach the highest of the minimums. This is the MLB rule.

Show the minimum below the list.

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
- MetricFlow reads `target/semantic_manifest.json`. The bot runs `dbt parse` when it starts.
  Restart the bot after a change to the metrics.
- Partial parsing is off in `dbt_project.yml`. With it on, dbt fails after an edit to a metrics file.
- Do not use the MetricFlow time filter for years. It drops years before 2000 and gives no error.
  Filter on the `season_number` dimension.
- The test used MetricFlow Python classes, not a documented API. An upgrade can break them.
  Keep this code in one file and test it.

### 7.2 Models

- Seed `negro_league_games`: league, season, and games, from the MLB table.
- `marts.league_games`: one row for each season and league, with the number of games and the PA and IP
  minimums.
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

All steps are done.

Differences from this plan:

- The models are `team_season_leagues`, `league_games`, and `batting_season_minimums` and
  `pitching_season_minimums`. The season marts join the minimums.
- Pitching also has home runs allowed and walks allowed, because section 5 needs them.
- W-L% uses 100 decisions when the minimum is at the limit, and innings for shorter periods.
- A team with no league in a season uses its league in the nearest season. A team that never has a
  league uses the AL and NL minimum. 1871 to 1875 is the National Association.

## 9. Open items

- Filters for league or team are not in this version.
