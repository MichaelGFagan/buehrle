"""Run dbt against whichever backend ``BUEHRLE_BACKEND`` selects.

Usage:
    buehrle dbt build
    buehrle dbt run --select marts
    buehrle dbt test

Everything after ``dbt`` is passed straight to the dbt CLI. This command points
dbt at the in-repo project and profile (``buehrle_dbt/profiles.yml``) and passes
in the database paths and DuckLake settings using the same helpers the loaders
use, so dbt reads and writes the same database the loaders wrote to. It installs
the dbt packages first if they are missing.
"""

import argparse
import os
import subprocess
import sys
from pathlib import Path

from loaders.dlt_utils import ducklake_catalog_dsn, ducklake_storage_path, resolve_backend, resolve_db_path

DBT_PROJECT_DIR = Path(__file__).resolve().parent.parent / 'buehrle_dbt'


def dbt_env() -> dict[str, str]:
    """Environment that the in-repo dbt profile reads (see buehrle_dbt/profiles.yml)."""
    env = dict(os.environ)
    env['BUEHRLE_BACKEND'] = resolve_backend()
    env['BUEHRLE_DB'] = str(Path(resolve_db_path()).resolve())
    env['BUEHRLE_DUCKLAKE_CATALOG'] = ducklake_catalog_dsn()
    env['BUEHRLE_DUCKLAKE_STORAGE'] = ducklake_storage_path()
    env['DBT_PROFILES_DIR'] = str(DBT_PROJECT_DIR)
    env['DBT_PROJECT_DIR'] = str(DBT_PROJECT_DIR)
    return env


def run_dbt(args: list[str]) -> int:
    env = dbt_env()
    command = [sys.executable, '-m', 'dbt.cli.main']
    if not (DBT_PROJECT_DIR / 'dbt_packages').exists() and args[:1] != ['deps']:
        status = subprocess.run([*command, 'deps'], env=env, cwd=DBT_PROJECT_DIR).returncode
        if status != 0:
            return status
    return subprocess.run([*command, *args], env=env, cwd=DBT_PROJECT_DIR).returncode


def register(subparsers):
    parser = subparsers.add_parser(
        'dbt', help='Run dbt on the active backend (e.g. buehrle dbt build)', description=__doc__,
    )
    parser.add_argument('dbt_args', nargs=argparse.REMAINDER, help='arguments passed through to dbt')
    parser.set_defaults(func=lambda args: main(parser, args))


def main(parser, args):
    raise SystemExit(run_dbt(args.dbt_args or ['--help']))
