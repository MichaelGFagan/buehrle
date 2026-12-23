import argparse
import datetime
import logging
from collections import deque
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor

import dlt
import polars as pl
import pyarrow as pa
from dlt.sources.helpers import requests

from loaders.cli import add_date_args, add_season_args, resolve_dates, run_loader, validate_scope_args
from loaders.dlt_utils import make_pipeline, to_arrow

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s', datefmt='%H:%M:%S')

TODAY = datetime.date.today()
SEASON_START_MONTH = 3
SEASON_END_MONTH = 12
SEASON_END_DAY = 31
EARLIEST_SEASON = 2008  # Statcast era
BASE_STATCAST_URL = 'https://baseballsavant.mlb.com/statcast_search/csv'

COLUMN_RENAMES = {
    'pitcher.1':   'pitcher_1',
    'fielder_2.1': 'fielder_2_1',
}

PRIMARY_KEYS = {'game_pk', 'at_bat_number', 'pitch_number'}

# Savant game-type filter: regular season (R) plus Wild Card (F), Division
# Series (D), League Championship Series (L), and World Series (W). Spring
# training (S) and the All-Star Game (A) are excluded. Each row's game_type
# column distinguishes them.
GAME_TYPES = 'R|F|D|L|W|'

# Savant returns at most this many rows. It keeps the newest pitches and drops the
# rest without an error, so a response this long is missing data.
MAX_ROWS = 25_000
# The busiest day so far has 5,369 pitches, so 4 days stay under the cap.
DAYS_PER_REQUEST = 4
REQUEST_TIMEOUT_SECONDS = 120
DEFAULT_WORKERS = 4  # requests at once

PIPELINE_NAME = 'statcast_pitches'  # destination schema (== dlt pipeline/dataset name)
# Status-grid watermark: {table: SQL expression yielding its time dimension}.
WATERMARKS = {'pitches': 'game_date'}


def _fetch_range(start_date: datetime.date, end_date: datetime.date):
    params = {
        'all': 'true',
        'type': 'details',
        'game_date_gt': start_date.strftime('%Y-%m-%d'),
        'game_date_lt': end_date.strftime('%Y-%m-%d'),
        'hfGT': GAME_TYPES,
        'min_pitches': 0,
        'min_results': 0,
        'group_by': 'name',
        'sort_col': 'pitches',
        'sort_order': 'desc',
        'min_abs': 0,
    }

    logging.info(f'Fetching statcast {start_date} to {end_date}')
    response = requests.get(BASE_STATCAST_URL, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
    response.raise_for_status()

    df = pl.read_csv(response.content, infer_schema=False)
    df = df.rename({k: v for k, v in COLUMN_RENAMES.items() if k in df.columns})
    return to_arrow(df, PRIMARY_KEYS)


def _fetch_complete(start_date: datetime.date, end_date: datetime.date) -> list[pa.Table]:
    """Return every pitch in a date range, splitting the range if Savant cuts it off."""
    table = _fetch_range(start_date, end_date)
    if table.num_rows < MAX_ROWS:
        return [table]
    if start_date == end_date:
        raise RuntimeError(f'Savant returned {table.num_rows} rows for {start_date}, so the day may be incomplete.')

    logging.info(f'{start_date} to {end_date} reached the row cap, splitting it')
    middle = start_date + (end_date - start_date) // 2
    return _fetch_complete(start_date, middle) + _fetch_complete(middle + datetime.timedelta(days=1), end_date)


def _date_chunks(start_date: datetime.date, end_date: datetime.date) -> Iterator[tuple[datetime.date, datetime.date]]:
    while start_date <= end_date:
        chunk_end = min(start_date + datetime.timedelta(days=DAYS_PER_REQUEST - 1), end_date)
        yield start_date, chunk_end
        start_date = chunk_end + datetime.timedelta(days=1)


def _fetch_chunks(
    start_date: datetime.date, end_date: datetime.date, workers: int
) -> Iterator[tuple[datetime.date, list[pa.Table]]]:
    """Yield (last date, tables) for each chunk in date order, downloading several at once."""
    executor = ThreadPoolExecutor(max_workers=workers)
    pending = deque()
    try:
        for chunk_start, chunk_end in _date_chunks(start_date, end_date):
            pending.append((chunk_end, executor.submit(_fetch_complete, chunk_start, chunk_end)))
            # Wait for the oldest chunk before adding more, so few tables sit in memory.
            if len(pending) == workers:
                finished_end, future = pending.popleft()
                yield finished_end, future.result()
        while pending:
            finished_end, future = pending.popleft()
            yield finished_end, future.result()
    finally:
        # After an error, don't start the requests that are still waiting.
        executor.shutdown(cancel_futures=True)


@dlt.resource(
    name='pitches',
    write_disposition='merge',
    primary_key=['game_pk', 'at_bat_number', 'pitch_number'],
)
def pitches(start_date: datetime.date, end_date: datetime.date, update: bool = False,
            today: datetime.date = TODAY, workers: int = 1) -> Iterator:
    state = dlt.current.resource_state()
    if update or 'last_date' not in state:
        from_date = start_date
    else:
        from_date = datetime.date.fromisoformat(state['last_date'])

    # Never request future dates: the season window ends Dec 31, but Statcast
    # has no data past today, so fetching them just wastes empty requests.
    if end_date > today:
        end_date = today
    for chunk_end, tables in _fetch_chunks(from_date, end_date, workers):
        yield from tables
        state['last_date'] = chunk_end.isoformat()


@dlt.source
def statcast_source(start_date: datetime.date, end_date: datetime.date, update: bool = False,
                    today: datetime.date = TODAY, workers: int = 1):
    yield pitches(start_date, end_date, update, today, workers)


def _season_bounds(year: int) -> tuple[datetime.date, datetime.date]:
    return datetime.date(year, SEASON_START_MONTH, 1), datetime.date(year, SEASON_END_MONTH, SEASON_END_DAY)


def _positive_int(text: str) -> int:
    number = int(text)
    if number < 1:
        raise argparse.ArgumentTypeError('must be 1 or more')
    return number


def register(subparsers):
    parser = subparsers.add_parser('statcast-pitches', help='Statcast pitch-level data')
    add_season_args(parser, EARLIEST_SEASON)
    add_date_args(parser)
    parser.add_argument('--full-refresh', action='store_true')
    parser.add_argument('--update', action='store_true')
    parser.add_argument('--workers', type=_positive_int, default=DEFAULT_WORKERS,
                        help=f'Savant requests at once (default: {DEFAULT_WORKERS})')
    parser.set_defaults(func=lambda args: main(parser, args))


def main(parser, args):
    validate_scope_args(parser, args)
    start_date, end_date = resolve_dates(args, EARLIEST_SEASON, _season_bounds)

    pipeline = make_pipeline(PIPELINE_NAME)

    source = statcast_source(
        start_date=start_date,
        end_date=end_date,
        update=args.update,
        workers=args.workers,
    )

    run_loader(pipeline, source, args)
