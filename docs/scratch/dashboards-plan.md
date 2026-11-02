# Plan: a framework for building buehrle dashboards with an agent

## Context

The goal is a framework that lets anyone who clones this repo build new dashboards on buehrle
data quickly. The dashboards are secondary. The user describes a dashboard to an agent, and the
agent writes it, takes a screenshot of the result, and shows it to the user. The user gives
feedback and the loop repeats until the page is right.

The framework has four parts:

- dashboard infrastructure that works on a fresh clone with no extra setup
- a dbt layer of documented, dashboard-ready tables
- a style config that controls how every dashboard looks
- an agent skill, plus a snapshot command, that drives the build-and-review loop

## Decisions

- **Tool:** [Observable Framework](https://observablehq.com/framework/). Pages are Markdown with
  JavaScript code blocks, and the build produces a static site. We picked it over Evidence for
  design freedom, [Observable Plot](https://observablehq.com/plot/) for charts, and
  [data loaders](https://observablehq.com/framework/data-loaders) that can be Python scripts
  reusing buehrle's backend code. Evidence's built-in data table is better than anything
  Observable ships, so tables are an open item (see below).
- **Node:** We're adding Node and npm alongside the Python toolchain for now.
- **Data source:** People who clone the repo use their own loaders. We use DuckLake on the home
  server. Dashboards read whichever backend `BUEHRLE_BACKEND` points at.
- **dbt layer:** Dashboards read only from dbt marts, never from raw loader schemas. The existing
  dbt models are dropped and rebuilt.
- **Season stat lines:** FanGraphs is the base. Other sources (Lahman, Baseball Reference,
  Statcast) add columns on top of it.
- **Templates:** Player pages, team pages, and similar are each one template that filters a
  shared data file in the browser by an ID in the URL (e.g. `/player?id=...`). We don't generate
  a page per player.
- **Style config:** One global config, with per-dashboard overrides in each page's front
  matter. It may cover colors, fonts, baseball number formats (`.312`, three-decimal rates), team
  colors, default stat sets for hitters and pitchers, and page layout templates.
- **Agent loop:** The agent shows the user a screenshot after each change. It doesn't critique
  its own screenshots yet.
- **Agent support:** The skill is agent-agnostic. It's a `SKILL.md` plus plain shell commands,
  so any agent that can run commands and read images can use it.
- **Hosting:** The home server serves the built site, reachable over Tailscale for now. The
  site will likely go public later, and we're OK republishing the derived data.
- **Refresh:** Nightly is enough.
- **Data dictionary:** Every stat in the marts gets an entry with its abbreviation, full name, and
  a plain-language definition, e.g. "Batting average (AVG): a player's hits divided by their
  at-bats." Stats specific to one site (wRC+, FIP, bWAR, Statcast metrics) quote or follow that
  site's official documentation and link to it, e.g. the
  [FanGraphs Library](https://library.fangraphs.com/),
  [Baseball Savant](https://baseballsavant.mlb.com/csv-docs), or
  [Baseball Reference](https://www.baseball-reference.com/about/war_explained.shtml). Standard
  stats can link to the [MLB glossary](https://www.mlb.com/glossary).
- **Component library:** Dashboards are assembled from a catalog of pre-made components, like a
  "build your own dashboard" kit. A component is a ready-to-use item such as "standard batting
  stats" or "team hitting": it already knows which mart it reads, which stats it shows, and how
  they're formatted. Components are a starting point. A user or agent can add or remove stats,
  change filters, or swap the chart type without rewriting the component. Users can also build
  items from scratch and save them as new components, which then show up in the catalog like
  the built-in ones.
- **Two layers:** Under the components sit a small number of building blocks (stat table, line
  chart, bar chart, player header, filters). A component is a building block plus saved settings:
  the data source, the stat list, sort order, filters, and display options. Pre-made components,
  customized components, and user-saved components are all the same thing, so they work the same
  way everywhere.
- **Catalog docs:** Each component is documented in one place with what it shows, the data it
  reads, the settings that can be changed, an example, and a screenshot.
- **Deferred:** Pitch-level drill-down.

## Phases

### Phase 0: Collate the data dictionary

- Inventory every stat and column the loaders produce, starting with FanGraphs (the base) and
  then Statcast, Baseball Reference, Lahman, Retrosheet, and the MLB Stats API.
- Write one entry per stat: our column name, abbreviation, full name, plain-language
  definition, a link to official documentation, which sources provide it, and its display
  format (e.g. `.312`, three decimals, percentage, whole number).
- Group stats that mean the same thing across sources (e.g. FanGraphs and Lahman home runs),
  and keep stats that only share a name apart (fWAR and bWAR are different stats).
- Store it as one machine-readable file (e.g. YAML) so the same entries can feed dbt column
  descriptions, display labels and number formats in the style config, the component catalog,
  and the agent skill. A Markdown version can be generated from it for people to read.
- Settle the column naming question here, since the dictionary is where our column names get
  decided.
- This phase comes first because the marts, the style config, and the components all take their
  names, labels, and formats from the dictionary.

### Phase 1: Rebuild the dbt layer

- Delete the existing models under `buehrle_dbt/models/`.
- Move the dbt connection config into the repo. Today it lives in `~/.dbt/profiles.yml` and points
  at `data/buehrle.duckdb`, which isn't the loaders' `data/buehrle-raw.duckdb`. The in-repo config
  should follow `BUEHRLE_BACKEND` the same way the loaders do, so a fresh clone works without
  editing anything outside the repo.
- Set up three layers: staging (one cleaned model per source table), intermediate (joins and the
  player ID crosswalk via Chadwick), and marts (the tables dashboards read).
- To start, build only the marts the player page needs: a player table and season batting and
  pitching lines, with FanGraphs as the base.
- Name mart columns from the data dictionary, and generate dbt column descriptions from it. Any
  new mart column needs a dictionary entry first.

### Phase 2: Dashboard foundation

- Add a `dashboards/` folder containing the Observable Framework project.
- Write a Python helper that data loaders use to connect to the active backend, reusing
  `loaders/dlt_utils.py`, and export marts to Parquet.
- Build one player page template that loads the shared Parquet files and filters by the player ID
  in the URL.
- Add task commands to run the dev server and build the site.

### Phase 3: Snapshot command

- Add a command such as `buehrle dashboards snapshot <page>` that renders a page in a headless
  browser ([Playwright](https://playwright.dev)) and saves a PNG.
- This comes early so the same loop gets used while building Phases 4 and 5, which tests the loop
  before anyone else relies on it.

### Phase 4: Style config

- Define the global config file and the front matter override format.
- Write a shared JS module that reads the config and applies it to charts, tables, and CSS.
  Pages never hard-code colors or number formats.

### Phase 5: Component library

- Build the building blocks first. Each takes data plus settings and reads number formats and
  labels from the style config and data dictionary.
- Define the component format: a small file per component naming its building block and its
  saved settings. A page uses a component by name and lists only the changes it wants, e.g.
  "standard batting stats, add bWAR, remove SB."
- Write the first pre-made components, starting with what the player page needs (standard
  batting stats, standard pitching stats, advanced batting stats) and then team hitting and team
  pitching for the team page.
- Add a way to save a customized or from-scratch item as a new component, either by the user
  copying the file or by asking the agent to save it.
- Add a gallery page to the site that renders every component with sample data, so users can
  browse what's available. The snapshot command can screenshot each entry, and those images go
  in the catalog docs so an agent can see what a component looks like before using it.
- The stat table is the most important building block. This is where we choose between [AG Grid](https://www.ag-grid.com),
  [Tabulator](https://tabulator.info), or building on Observable's
  [`Inputs.table`](https://observablehq.com/framework/inputs/table). It needs sorting, search,
  per-column formats from the style config, conditional formatting, grouped headers, and row
  links to other pages.
- Add the team page as the second template, along with the marts it needs. It should be built
  almost entirely from catalog components, which tests whether the catalog is complete enough.
- When a dashboard needs something the catalog doesn't have, the new piece gets added to the
  catalog rather than written inline in the page, so the next dashboard can reuse it.

### Phase 6: Agent skill

- Write an agent-agnostic `SKILL.md` covering the marts and what's in them (via the data
  dictionary), the style config, the component catalog, and the loop steps: write the page, run the snapshot command, show the user,
  revise.
- Point to it from `AGENTS.md` so agents find it.

### Phase 7: Nightly pipeline and serving

- Extend the nightly systemd job to run loads, then `dbt build`, then the site build.
- Serve the built site from the home server over Tailscale.

## Open questions

- **Table library:** AG Grid, Tabulator, or `Inputs.table` with custom code. We'll decide in
  Phase 5.
- **Player ID in URLs:** FanGraphs is the base, but the URL could use the FanGraphs ID, the
  MLBAM ID, or Chadwick's person key. Players without a FanGraphs ID (if any exist in the marts)
  would need a fallback.
- **dbt on DuckLake:** We still need to confirm dbt-duckdb can attach the DuckLake catalog.
- **Column naming:** Marts could keep source-style names (`avg`, `wrc_plus`), spell them out
  (`batting_average`, `weighted_runs_created_plus`), or provide both. This needs a decision
  during Phase 0.
- **How dashboards are assembled:** Pages could call components directly in Observable's
  Markdown and JavaScript, or be described in a simpler config file (e.g. YAML listing components
  in order with their changes) that gets turned into a page. The config file is easier for
  non-coders and harder for an agent to get wrong, but it limits what a page can do. The
  add/subtract model leans toward config files, since a component plus a list of changes is
  naturally data, not code.
- **Where user-saved components live:** In the repo next to the built-in ones, or in a separate
  folder (e.g. `dashboards/components/custom/`) so a user's own components don't collide with
  upstream changes when they pull.
- **Public hosting:** We need to work out what changes when the site moves from Tailscale to the
  public internet.
