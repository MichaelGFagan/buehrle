# Best practice guides

Source: <https://docs.getdbt.com/best-practices?version=1>

Learn how dbt Labs approaches building projects through our current viewpoints on structure, style, and setup.

## How we structure our dbt projects

- [How we structure our dbt projects](./how-we-structure/1-guide-overview.md)
- [Staging: Preparing our atomic building blocks](./how-we-structure/2-staging.md)
- [Intermediate: Purpose-built transformation steps](./how-we-structure/3-intermediate.md)
- [Marts: Business-defined entities](./how-we-structure/4-marts.md)
- [The rest of the project](./how-we-structure/5-the-rest-of-the-project.md)
- [Mapping project folders to warehouse schemas](./how-we-structure/6-mapping-folders-to-warehouse.md)

## How we style our dbt projects

- [How we style our dbt projects](./how-we-style/0-how-we-style-our-dbt-projects.md)
- [How we style our dbt models](./how-we-style/1-how-we-style-our-dbt-models.md)
- [How we style our SQL](./how-we-style/2-how-we-style-our-sql.md)
- [How we style our Python](./how-we-style/3-how-we-style-our-python.md)
- [How we style our Jinja](./how-we-style/4-how-we-style-our-jinja.md)
- [How we style our YAML](./how-we-style/5-how-we-style-our-yaml.md)
- [Now it's your turn](./how-we-style/6-how-we-style-conclusion.md)

## How we build our metrics

- [Intro to the dbt Semantic Layer](./how-we-build-our-metrics/semantic-layer-1-intro.md)
- [Set up the dbt Semantic Layer](./how-we-build-our-metrics/semantic-layer-2-setup.md)
- [Building semantic models](./how-we-build-our-metrics/semantic-layer-3-build-semantic-models.md)
- [Building metrics](./how-we-build-our-metrics/semantic-layer-4-build-metrics.md)
- [More advanced metrics](./how-we-build-our-metrics/semantic-layer-5-advanced-metrics.md)
- [Tactical terminology](./how-we-build-our-metrics/semantic-layer-6-terminology.md)
- [Semantic structure](./how-we-build-our-metrics/semantic-layer-7-semantic-structure.md)
- [Refactor an existing rollup](./how-we-build-our-metrics/semantic-layer-8-refactor-a-rollup.md)
- [Best practices](./how-we-build-our-metrics/semantic-layer-9-conclusion.md)

## How to use Wizard in your dbt project

- [How to use Wizard in your dbt project](./how-to-use-wizard/wizard-1-intro.md)
- [Understanding a dbt project with dbt Wizard](./how-to-use-wizard/wizard-2-understand-project.md)
- [Validating dbt changes with dbt Wizard](./how-to-use-wizard/wizard-3-validate-changes.md)
- [Adding data-informed tests with dbt Wizard](./how-to-use-wizard/wizard-4-data-informed-tests.md)
- [Debugging a failed dbt job with dbt Wizard](./how-to-use-wizard/wizard-5-debug-failed-job.md)
- [Developing with production deferral in dbt Wizard](./how-to-use-wizard/wizard-6-production-deferral.md)
- [Building Semantic Layer definitions with dbt Wizard](./how-to-use-wizard/wizard-7-semantic-layer.md)
- [Extending dbt Wizard with plugins and hooks](./how-to-use-wizard/wizard-8-plugins-hooks.md)

## How we build our dbt Mesh projects

- [Intro to dbt Mesh](./how-we-mesh/mesh-1-intro.md)
- [Who is dbt Mesh for?](./how-we-mesh/mesh-2-who-is-dbt-mesh-for.md)
- [Deciding how to structure your dbt Mesh](./how-we-mesh/mesh-3-structures.md)
- [Implementing your mesh plan](./how-we-mesh/mesh-4-implementation.md)
- [Coordinating model versions](./how-we-mesh/mesh-6-coordinate-versions.md)
- [dbt Mesh FAQs](./how-we-mesh/mesh-5-faqs.md)

## How to handle real-time data

- [Near real-time data in dbt](./how-we-handle-real-time-data/1-intro.md)
- [Incremental patterns for near real-time data](./how-we-handle-real-time-data/2-incremental-patterns.md)
- [Warehouse-native features for real-time data](./how-we-handle-real-time-data/3-warehouse-native-features.md)
- [Lambda views for near real-time dashboards](./how-we-handle-real-time-data/4-lambda-views.md)
- [Views-only pattern for maximum freshness](./how-we-handle-real-time-data/5-views-only-pattern.md)
- [Operational considerations for near real-time data](./how-we-handle-real-time-data/6-operational-considerations.md)

## How to handle change data capture

- [Change data capture in dbt](./how-we-handle-cdc/1-intro.md)
- [Choosing incremental models or snapshots](./how-we-handle-cdc/2-choosing-incremental-or-snapshots.md)

## Materialization best practices

- [Materializations best practices](./materializations/materializations-guide-1-guide-overview.md)
- [Available materializations](./materializations/materializations-guide-2-available-materializations.md)
- [Configuring materializations](./materializations/materializations-guide-3-configuring-materializations.md)
- [Incremental models in-depth](./materializations/materializations-guide-4-incremental-models.md)
- [Best practices for materializations](./materializations/materializations-guide-5-best-practices.md)
- [Examining our builds](./materializations/materializations-guide-6-examining-builds.md)
- [Conclusion](./materializations/materializations-guide-7-conclusion.md)

## Other guides

- [Idempotence in dbt](./idempotence.md)
- [Don't nest your curlies](./dont-nest-your-curlies.md)
- [Clone incremental models as the first step of your CI job](./clone-incremental-models.md)
- [Optimize static analysis for development and deployment](./optimize-static-analysis-for-development-and-deployment.md)
- [Writing custom generic data tests](./custom-generic-tests.md)
- [Best practices for workflows](./best-practice-workflows.md)
- [Best practices for dbt and Unity Catalog](./dbt-unity-catalog-best-practices.md)
