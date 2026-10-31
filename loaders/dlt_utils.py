import os

import dlt
import polars as pl
import pyarrow as pa
from dlt.destinations.exceptions import DatabaseUndefinedRelation

DEFAULT_DB_PATH = os.path.join(os.path.dirname(__file__), '../data/buehrle-raw.duckdb')

_DEFAULT_DUCKLAKE_DSN = 'postgresql://buehrle:buehrle@localhost:5432/buehrle_ducklake'
_DEFAULT_DUCKLAKE_STORAGE = os.path.join(os.path.dirname(__file__), '../data/ducklake/')


def resolve_backend() -> str:
    """Active destination backend: ``'duckdb'`` (default) or ``'ducklake'``.

    Reads ``BUEHRLE_BACKEND`` at call time so it can be set per-invocation.
    """
    return os.environ.get('BUEHRLE_BACKEND', 'duckdb')


def ducklake_catalog_dsn() -> str:
    """Postgres DSN for the DuckLake catalog.

    Override with ``BUEHRLE_DUCKLAKE_CATALOG``; defaults to the local Docker
    instance defined in ``docker-compose.yml``.
    """
    return os.environ.get('BUEHRLE_DUCKLAKE_CATALOG', _DEFAULT_DUCKLAKE_DSN)


def ducklake_storage_path() -> str:
    """Directory where DuckLake writes Parquet data files.

    Override with ``BUEHRLE_DUCKLAKE_STORAGE``; defaults to ``data/ducklake/``
    under the repo root.

    Normalised (``..`` segments collapsed, trailing separator kept) so it
    byte-matches the ``data_path`` dlt records in the catalog. Without this the
    read path's ``ATTACH`` fails with a "does not match existing data path"
    error, since the write path's raw ``loaders/../data/ducklake/`` differs from
    the stored, normalised value.

    A remote URI (anything containing ``://``, e.g. ``s3://bucket/ducklake/``)
    is returned as-is apart from collapsing to a single trailing ``/``. Running
    it through ``os.path.normpath`` would corrupt the scheme separator
    (``s3://bucket/`` -> ``s3:/bucket/``).
    """
    raw = os.environ.get('BUEHRLE_DUCKLAKE_STORAGE', _DEFAULT_DUCKLAKE_STORAGE)
    if '://' in raw:
        return raw.rstrip('/') + '/'
    return os.path.normpath(raw) + os.sep


def ducklake_s3_config() -> dict[str, str] | None:
    """S3-compatible credentials for a remotely-readable DuckLake, or None.

    Returns ``None`` unless ``BUEHRLE_DUCKLAKE_STORAGE`` is a remote URI, in
    which case the S3 access keys / endpoint / region are read from env. Keeps
    the local DuckLake dir path (no ``://``) on the credential-free code path.
    """
    if '://' not in ducklake_storage_path():
        return None
    return {
        'key_id': os.environ['BUEHRLE_DUCKLAKE_S3_KEY_ID'],
        'secret': os.environ['BUEHRLE_DUCKLAKE_S3_SECRET'],
        'endpoint': os.environ['BUEHRLE_DUCKLAKE_S3_ENDPOINT'],
        'region': os.environ.get('BUEHRLE_DUCKLAKE_S3_REGION', ''),
    }


def scraper_request_kwargs() -> dict:
    """Extra requests.get() kwargs for scrapers blocked by Cloudflare.

    Several scraped sources (Baseball Reference, Fangraphs) sit behind
    Cloudflare, which blocks cloud provider IP ranges outright regardless of
    the requesting client. The home server and local machines aren't blocked,
    so ``PROXY_URL`` is normally unset and this returns ``{}``. If loaders run
    from a blocked network, ``PROXY_URL`` points at a proxy/unlocker service
    (e.g. IPRoyal's Unblocker) that routes around it.

    ``verify=False`` is included alongside the proxy because unlocker-style
    proxies terminate TLS themselves to solve the site's JS challenge,
    presenting their own certificate rather than the target's. Only disabled
    when routing through this specific proxy, not globally.
    """
    url = os.environ.get('PROXY_URL')
    if not url:
        return {}
    return {'proxies': {'http': url, 'https': url}, 'verify': False}


def resolve_db_path() -> str:
    """The DuckDB file every loader writes to.

    Honors the ``BUEHRLE_DB`` env var so smoke tests (and any tooling) can
    redirect loads to a throwaway database without touching the real one;
    falls back to the checked-in ``data/buehrle-raw.duckdb``. Read at call time
    so the override can be set per-invocation.
    """
    return os.environ.get('BUEHRLE_DB') or DEFAULT_DB_PATH


def make_pipeline(name: str):
    if resolve_backend() == 'ducklake':
        from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials
        s3 = ducklake_s3_config()
        if s3:
            from dlt.common.configuration.specs import AwsCredentials
            from dlt.common.storages.configuration import FilesystemConfiguration
            storage = FilesystemConfiguration(
                bucket_url=ducklake_storage_path(),
                credentials=AwsCredentials(
                    aws_access_key_id=s3['key_id'],
                    aws_secret_access_key=s3['secret'],
                    endpoint_url=s3['endpoint'],
                    region_name=s3['region'] or None,
                    s3_url_style='path',
                ),
            )
        else:
            storage = ducklake_storage_path()
        credentials = DuckLakeCredentials(
            catalog=ducklake_catalog_dsn(),
            storage=storage,
        )
        destination = dlt.destinations.ducklake(credentials=credentials)
    else:
        destination = dlt.destinations.duckdb(resolve_db_path())
    return dlt.pipeline(
        pipeline_name=name,
        destination=destination,
        dataset_name=name,
    )


def open_read_connection(db_path: str | None = None):
    """Open a read-only connection to whichever backend is active.

    - ``duckdb``: connects directly to the ``.duckdb`` file, read-only.
      ``db_path`` overrides ``resolve_db_path()`` so callers that accept a
      ``--db`` flag (e.g. ``state``, the TUI) can honour it.
    - ``ducklake``: opens an in-memory DuckDB session, installs the required
      extensions, attaches the DuckLake catalog read-only, and sets it as the
      active database so callers can use the same ``information_schema`` and
      ``"schema"."table"`` queries used everywhere. ``db_path`` is ignored.

    The caller is responsible for closing the returned connection.
    """
    import duckdb

    if resolve_backend() == 'ducklake':
        con = duckdb.connect()
        con.execute('INSTALL ducklake; LOAD ducklake;')
        con.execute('INSTALL postgres; LOAD postgres;')
        dsn = ducklake_catalog_dsn()
        storage = ducklake_storage_path()
        s3 = ducklake_s3_config()
        if s3:
            con.execute('INSTALL httpfs; LOAD httpfs;')
            # DuckDB's S3 secret wants a bare host:port plus USE_SSL, unlike
            # dlt's filesystem credential above which takes a full endpoint
            # URL. Accept either form in BUEHRLE_DUCKLAKE_S3_ENDPOINT and split
            # out the scheme here so 'http://localhost:19000' and a plain
            # 'objects.example.com' both work.
            from urllib.parse import urlsplit
            endpoint = s3['endpoint']
            parsed = urlsplit(endpoint if '://' in endpoint else f'https://{endpoint}')
            use_ssl = parsed.scheme != 'http'
            region = f", REGION '{s3['region']}'" if s3['region'] else ''
            con.execute(
                "CREATE SECRET ducklake_s3 (TYPE s3, "
                f"KEY_ID '{s3['key_id']}', SECRET '{s3['secret']}', "
                f"ENDPOINT '{parsed.netloc}', URL_STYLE 'path', "
                f"USE_SSL {str(use_ssl).lower()}{region})"
            )
        # METADATA_SCHEMA must match where dlt's ducklake destination stores its
        # catalog tables (the postgres 'ducklake' schema); the DuckLake default
        # would look elsewhere and report the catalog as missing.
        con.execute(
            f"ATTACH 'ducklake:postgres:{dsn}' AS ducklake "
            f"(DATA_PATH '{storage}', READ_ONLY, METADATA_SCHEMA 'ducklake')"
        )
        con.execute('USE ducklake;')
        return con
    else:
        return duckdb.connect(db_path or resolve_db_path(), read_only=True)


def handle_full_refresh(pipeline) -> None:
    with pipeline.destination_client() as client:
        try:
            client.drop_storage()
        except DatabaseUndefinedRelation:
            pass
    pipeline.drop()


def to_arrow(df: pl.DataFrame, primary_keys: set[str]) -> pa.Table:
    table = df.to_arrow()
    schema = pa.schema([
        (f.with_type(pa.utf8()) if f.type == pa.large_utf8() else f)
            .with_nullable(f.name not in primary_keys)
        for f in table.schema
    ])
    return table.cast(schema)
