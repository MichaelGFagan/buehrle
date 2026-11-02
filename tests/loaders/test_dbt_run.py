from pathlib import Path

from loaders import dbt_run


def test_dbt_env_follows_the_active_backend(monkeypatch, tmp_path):
    db = tmp_path / 'custom.duckdb'
    monkeypatch.setenv('BUEHRLE_BACKEND', 'duckdb')
    monkeypatch.setenv('BUEHRLE_DB', str(db))
    env = dbt_run.dbt_env()
    assert env['BUEHRLE_BACKEND'] == 'duckdb'
    assert env['BUEHRLE_DB'] == str(db.resolve())
    assert Path(env['DBT_PROFILES_DIR']) == dbt_run.DBT_PROJECT_DIR
    assert (dbt_run.DBT_PROJECT_DIR / 'profiles.yml').exists()


def test_dbt_env_passes_ducklake_settings(monkeypatch):
    monkeypatch.setenv('BUEHRLE_BACKEND', 'ducklake')
    monkeypatch.setenv('BUEHRLE_DUCKLAKE_CATALOG', 'postgresql://u:p@host:1/db')
    monkeypatch.setenv('BUEHRLE_DUCKLAKE_STORAGE', '/tmp/lake')
    env = dbt_run.dbt_env()
    assert env['BUEHRLE_BACKEND'] == 'ducklake'
    assert env['BUEHRLE_DUCKLAKE_CATALOG'] == 'postgresql://u:p@host:1/db'
    assert env['BUEHRLE_DUCKLAKE_STORAGE'] == '/tmp/lake/'


def test_run_dbt_installs_packages_first_when_missing(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(dbt_run, 'DBT_PROJECT_DIR', tmp_path)

    def fake_run(cmd, **kwargs):
        calls.append(cmd[3:])
        return type('Result', (), {'returncode': 0})()

    monkeypatch.setattr(dbt_run.subprocess, 'run', fake_run)
    assert dbt_run.run_dbt(['build']) == 0
    assert calls == [['deps'], ['build']]
