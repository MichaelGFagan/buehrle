"""Leaderboard stats and their SQL, from MetricFlow. No Discord code here.

This is the only file that uses MetricFlow's Python classes. They are not a
documented API, so an upgrade of dbt-metricflow can break them.

The stats come from dbt: each metric with a ``leaderboard`` entry in its ``meta``
(see buehrle_dbt/models/marts/*_seasons.yml) is one stat.
"""

import json
import os
import threading
from dataclasses import dataclass
from pathlib import Path

from loaders.dbt_run import DBT_PROJECT_DIR, dbt_env

MAX_SUGGESTIONS = 25

# Summed with a rate stat, to apply its minimum: playing time, the player's
# adjustment to the AL/NL minimum, and playing time in the Negro Leagues.
_MINIMUM_METRICS = {
    'batting': ('batting_pa', 'batting_pa_minimum_over_mlb', 'batting_negro_league_ab'),
    'pitching': ('pitching_outs', 'pitching_outs_minimum_over_mlb', 'pitching_negro_league_outs'),
}
_DECISION_METRICS = ('pitching_w', 'pitching_l')


@dataclass(frozen=True)
class Stat:
    metric: str
    kind: str  # 'batting' or 'pitching'
    label: str
    aliases: tuple[str, ...]
    format: str
    ascending: bool
    minimum: str | None  # None (counting stat), 'playing_time', or 'decisions'

    @property
    def season_column(self) -> str:
        """Name of the season column in a single season query."""
        return f'{self.kind}_season__season_number'


def _normalize(text: str) -> str:
    return ' '.join(text.lower().replace('.', '').split())


def read_stats(manifest_path: Path) -> list[Stat]:
    """Every leaderboard stat in the semantic manifest, batting first."""
    manifest = json.loads(manifest_path.read_text())
    stats = []
    for metric in manifest['metrics']:
        meta = ((metric.get('config') or {}).get('meta') or {}).get('leaderboard')
        if not meta:
            continue
        stats.append(
            Stat(
                metric=metric['name'],
                kind=metric['name'].split('_', 1)[0],
                label=meta['label'],
                aliases=tuple(meta['aliases']),
                format=meta['format'],
                ascending=meta['order'] == 'asc',
                minimum=meta.get('minimum'),
            )
        )
    return sorted(stats, key=lambda stat: stat.kind != 'batting')


class StatCatalog:
    """Looks up stats by alias."""

    def __init__(self, stats: list[Stat]):
        self.stats = stats
        self._by_name: dict[str, Stat] = {}
        for stat in stats:
            for name in (stat.metric, stat.label, *stat.aliases):
                key = _normalize(name)
                if self._by_name.setdefault(key, stat) != stat:
                    raise ValueError(f'{name!r} is an alias of both {self._by_name[key].metric} and {stat.metric}')

    def find(self, text: str) -> Stat | None:
        return self._by_name.get(_normalize(text))

    def search(self, text: str) -> list[Stat]:
        """Suggestions while the user types: exact alias, then start of an alias, then a word."""
        typed = _normalize(text)
        exact = self._by_name.get(typed)

        def score(stat: Stat) -> int | None:
            names = [_normalize(name) for name in (stat.label, *stat.aliases)]
            if stat == exact:
                return 0
            if any(name.startswith(typed) for name in names):
                return 1
            if any(word.startswith(typed) for name in names for word in name.split()):
                return 2
            return None

        scored = [(score(stat), position, stat) for position, stat in enumerate(self.stats)]
        found = sorted((item for item in scored if item[0] is not None), key=lambda item: item[:2])
        return [stat for _, _, stat in found[:MAX_SUGGESTIONS]]


class MetricLayer:
    """MetricFlow, loaded once. Run `buehrle dbt parse` before you make one."""

    def __init__(self, project_dir: Path = DBT_PROJECT_DIR):
        # Slow imports, only needed here.
        from dbt.adapters.duckdb.connections import DuckDBConnectionManager
        from dbt.adapters.factory import cleanup_connections
        from dbt_metricflow.cli.cli_configuration import CLIConfiguration

        os.environ.update(dbt_env())
        os.environ['DBT_PROJECT_DIR'] = os.environ['DBT_PROFILES_DIR'] = str(project_dir)
        configuration = CLIConfiguration()
        configuration.setup(dbt_profiles_path=project_dir, dbt_project_path=project_dir, configure_file_logging=False)
        self._engine = configuration.mf
        # Setup tests the database connection and dbt-duckdb keeps it open. Close it,
        # or a DuckDB file stays locked against the loaders.
        cleanup_connections()
        DuckDBConnectionManager.close_all_connections()
        self._lock = threading.Lock()
        self.catalog = StatCatalog(read_stats(project_dir / 'target' / 'semantic_manifest.json'))

    def sql(self, stat: Stat, single_season: bool, from_year: int, to_year: int) -> str:
        """SQL with one row per player (or player and season) and the stat's columns.

        It has no minimum, order, or limit. discord_bot/queries.py adds those.
        """
        from metricflow.engine.metricflow_engine import MetricFlowQueryRequest

        metric_names = [stat.metric]
        if stat.minimum:
            metric_names += [name for name in _MINIMUM_METRICS[stat.kind] if name != stat.metric]
        if stat.minimum == 'decisions':
            metric_names += _DECISION_METRICS

        group_by = ['player'] + ([stat.season_column] if single_season else [])
        # Not MetricFlow's time constraint: it silently drops years before 2000.
        season = f"{{{{ Dimension('{stat.kind}_season__season_number') }}}}"
        request = MetricFlowQueryRequest.create(
            metric_names=metric_names,
            group_by_names=group_by,
            where_constraints=[f'{season} between {int(from_year)} and {int(to_year)}'],
        )
        with self._lock:
            return self._engine.explain(request).sql_statement.sql
