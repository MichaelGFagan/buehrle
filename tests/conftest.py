import pytest

# Environment variables that choose where loaders write. A developer's .env
# (loaded by loaders/dlt_utils.py) or shell may set these to the real DuckLake
# catalog, so clear them for every test.
BACKEND_ENV_VARS = (
    'BUEHRLE_BACKEND',
    'BUEHRLE_DUCKLAKE_CATALOG',
    'BUEHRLE_DUCKLAKE_STORAGE',
    'BUEHRLE_MAX_CONCURRENCY',
)


@pytest.fixture(autouse=True)
def isolate_backend(monkeypatch, tmp_path):
    """Keep tests off the real databases.

    Tests run on the default DuckDB backend, and BUEHRLE_DB points at a
    throwaway file, so a test that misses its make_pipeline patch writes to
    tmp_path instead of data/buehrle-raw.duckdb or DuckLake.
    """
    for name in BACKEND_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv('BUEHRLE_DB', str(tmp_path / 'isolated.duckdb'))
