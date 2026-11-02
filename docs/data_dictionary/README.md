# Data dictionary

`stats.yml` is the single source of truth for what each stat is called, how it is defined, and how it is displayed. Marts, dbt column descriptions, the style config, the component catalog, and the agent skill all read from it. `stats.md` is generated from it for people to read.

Edit `stats.yml`, then run:

```bash
uv run python docs/data_dictionary/build.py          # validate and regenerate stats.md
uv run python docs/data_dictionary/build.py --check  # validate only
```

The same validation runs in the test suite.

## Rule for marts

Every mart column needs an entry in `stats.yml` (under `stats` or `identifiers`) before it is added. The entry key is the mart column name.

## Column naming decision

Mart columns use the short, source-style name that people type, not the spelled-out name. The spelled-out name lives in the `name` field and is what dashboards show as a label. Spelled-out columns would make every query longer (`weighted_runs_created_plus` vs `wrc_plus`), and the abbreviation is already the shared vocabulary of baseball data. We do not provide both, since duplicate columns invite drift.

Rules:

- Lowercase snake_case, from the standard abbreviation: `avg`, `obp`, `woba`, `wrc_plus`, `xfip`.
- `%` becomes `_pct`, `+` becomes `_plus`, `-` becomes `_minus`, `/` becomes `_`: `bb_pct`, `era_minus`, `k_9`, `gb_fb`, `hr_fb`.
- Names that would start with a digit are spelled out: `singles`, `doubles`, `triples` (not `1b`, `2b`, `3b`).
- Stats that share a name but are not the same stat get a source marker: `fwar` and `bwar`, and the Baseball Reference WAR components are prefixed `bwar_`.
- A stat with the same meaning in several sources has one entry and lists every raw column under `sources`. Batting and pitching versions of one stat (`hr`, `bb`, `so`, `avg`) share an entry too, and the `definition` covers both. Marts keep them in separate tables.
- Percentages are stored as fractions (0-1). Sources that report points (0-100) are listed under `points_in`, and staging models divide them by 100.

The loaders' raw column names are unchanged. A staging model renames raw columns to mart names using `sources`.

## Entry fields

| Field | Meaning |
|---|---|
| `abbr` | Abbreviation as shown in a table header. |
| `name` | Full name, used for labels. |
| `definition` | Plain-language definition. Site-specific stats quote or follow that site's documentation. |
| `url` | Official documentation (FanGraphs Library, Baseball Savant, Baseball Reference, MLB glossary). |
| `format` | A key from `formats`. Describes display, not storage. |
| `category` | Grouping for the Markdown output and for picking default stat sets. |
| `roles` | Subset of `batting`, `pitching`, `fielding`. |
| `sources` | Raw columns that provide this stat, as `<schema>.<table>.<column>`. |
| `points_in` | Subset of `sources` that report percentages as 0-100. |
| `distinct_from` | Stats with a similar name that are not the same stat. |
| `needs_review` | The definition or source mapping has not been checked against official documentation yet. |
| `notes` | Anything a mart author should know. |

## What is and is not covered

Covered, one entry per stat: the FanGraphs batting, pitching, and fielding headline stats, Baseball Reference WAR, Statcast leaderboard stats, the Lahman columns that overlap with these, and the ID columns across sources.

Listed as `families` but not yet defined: FanGraphs pitch-type columns (several hundred), percentile ranks, Savant arsenal and fielding detail tables, and Lahman tables that are not season stat lines. A mart that wants one of these adds individual entries first.

Listed under `game_level_sources` but not defined: Statcast pitches, Retrosheet game logs and events, MLB Stats API schedules, draft results, and the Chadwick register. No planned mart reads them yet.

## Known data caveats

- The live `data/buehrle-raw.duckdb` FanGraphs tables were loaded before the loader applied `FangraphsNamingConvention` (they have `bbx` for `BB%`, `w_r_cx` for `wRC+`). The `sources` in `stats.yml` use the convention in `loaders/fangraphs/fangraphs.py` and `docs/fangraphs_column_naming.md`. Reload FanGraphs with `--full-history --full-refresh` before building staging models against that database.
- FanGraphs returns `FB%` (fly ball rate) and `FB%1` (fastball usage). The loader names them `fb_pct` and `fastball_pct`. `fastball_pct` has no dictionary entry yet.
- Entries marked `needs_review` should be checked against the linked documentation before they are shown to users.
