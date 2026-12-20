# dbt project conventions

Follow the dbt Labs best practice guides in `dbt_best_practices/` when you write or change anything in this project. Start with `dbt_best_practices/README.md`, which lists every guide.

Read the guides that match the task before you start:

| Task | Guides |
|---|---|
| Adding or moving models, choosing a layer, naming files | `how-we-structure/` |
| Writing SQL, Jinja, YAML, or Python models; naming columns | `how-we-style/` |
| Choosing a materialization or writing an incremental model | `materializations/`, `idempotence.md` |
| Tracking changes in source data (snapshots, CDC) | `how-we-handle-cdc/` |
| Writing tests | `custom-generic-tests.md`, `best-practice-workflows.md` |
| Defining metrics or semantic models | `how-we-build-our-metrics/` |

## When this project differs from the guides

This project's own rules win. `README.md` describes them, and the most important ones are:

- Column names and descriptions come from `docs/data_dictionary/stats.yml`. Add a dictionary entry before you add a column.
- Each model has its own YAML file, named after the model and kept next to its SQL (`stg_fangraphs__batting.yml` beside `stg_fangraphs__batting.sql`). This goes against the dbt guide, which asks for one `_<dir>__models.yml` per folder. Per-model files keep diffs small and avoid editing a large shared file. Source definitions stay in one `_<source>__sources.yml` per folder.
- Staging models and their YAML are edited by hand. The generator that wrote them first is gone.
- Layer schemas and materializations are set per folder in `dbt_project.yml`. Configure a single model only when it needs to differ from its folder.

If a guide and the existing code disagree and `README.md` doesn't settle it, follow the existing code and point out the conflict in your reply instead of changing the convention on your own.
