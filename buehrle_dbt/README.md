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
| intermediate | `intermediate` | view | Joins and the player ID crosswalk through Chadwick. |
| marts | `marts` | table | What dashboards read. |

Marts so far: `players` (one row per FanGraphs player with IDs from every source), `batting_seasons` and `pitching_seasons` (one row per player, season, team, and season leg; FanGraphs is the base).

Dashboards read marts only. Staging is generated for FanGraphs and written by hand for Chadwick. Only the source tables the current marts need are staged so far.

## Column names and descriptions

Column names and descriptions come from `docs/data_dictionary/stats.yml`. Run `task dbt-generate` after changing the dictionary or a model. It regenerates the FanGraphs staging SQL and every `_models.yml`, and it fails when a model has a column the dictionary doesn't. To add a mart column, add the dictionary entry first, then the column to the model's final `select` (one column per line, so the generator can read it), then regenerate. Don't edit `_models.yml` or the generated staging SQL by hand; tests in `tests/dbt/` fail when they are stale.

## Before the first build

FanGraphs data loaded before `FangraphsNamingConvention` was wired into the loader has the wrong column names (`bbx`, `w_r_cx`). Reload it with `uv run buehrle load fangraphs --full-history --full-refresh` before building. Staging fails with a "column not found" error otherwise.

## Known gaps

- `team` keeps FanGraphs' abbreviations (`KCR`, `SFG`). The team crosswalk comes with the team page.
- Players who were traded mid-season have one row per team and no season-total row.
- Fielding, Statcast, Baseball Reference, and Lahman stats are not in the marts yet.
