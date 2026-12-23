import datetime
import sys
import threading
import time

import dlt
import duckdb
import polars as pl
import pyarrow as pa
import pytest
import responses

import loaders.__main__ as loaders_main
from loaders.dlt_utils import to_arrow
from loaders.statcast import statcast_pitches as sp

URL = sp.BASE_STATCAST_URL


@responses.activate
def test_fetch_range_returns_arrow_with_renamed_columns():
    responses.add(
        responses.GET, URL,
        body='game_pk,at_bat_number,pitch_number,pitcher.1,fielder_2.1\n718000,1,1,500,600',
        status=200,
    )
    table = sp._fetch_range(datetime.date(2024, 4, 1), datetime.date(2024, 4, 30))
    assert isinstance(table, pa.Table)
    assert 'pitcher_1' in table.column_names
    assert 'fielder_2_1' in table.column_names
    assert 'pitcher.1' not in table.column_names


@responses.activate
def test_fetch_range_requests_regular_season_and_playoffs():
    responses.add(responses.GET, URL, body='game_pk,at_bat_number,pitch_number\n718000,1,1', status=200)
    sp._fetch_range(datetime.date(2024, 10, 1), datetime.date(2024, 10, 31))
    game_types = responses.calls[0].request.params['hfGT']
    assert set(filter(None, game_types.split('|'))) == {'R', 'F', 'D', 'L', 'W'}


def _build_pipeline(tmp_path, name='statcast_pitches_test'):
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.duckdb(str(tmp_path / 'test.duckdb')),
        dataset_name=name,
        pipelines_dir=str(tmp_path / 'dlt'),
    )


@pytest.fixture
def stub_fetch(monkeypatch):
    """Replace _fetch_range with a counter that returns one row per call."""
    calls = []

    def fake(start, end):
        calls.append((start, end))
        df = pl.DataFrame({
            'game_pk': [f'game_{len(calls)}'],
            'at_bat_number': ['1'],
            'pitch_number': ['1'],
        })
        return to_arrow(df, sp.PRIMARY_KEYS)

    monkeypatch.setattr(sp, '_fetch_range', fake)
    return calls


def test_pipeline_loads_one_request(tmp_path, stub_fetch):
    pipeline = _build_pipeline(tmp_path)
    pipeline.run(sp.statcast_source(datetime.date(2024, 4, 1), datetime.date(2024, 4, 4)))

    assert stub_fetch == [(datetime.date(2024, 4, 1), datetime.date(2024, 4, 4))]
    con = duckdb.connect(str(tmp_path / 'test.duckdb'))
    rows = con.execute('SELECT game_pk FROM statcast_pitches_test.pitches').fetchall()
    assert rows == [('game_1',)]


def test_requests_cover_every_date_across_year_boundary(tmp_path, stub_fetch):
    pipeline = _build_pipeline(tmp_path)
    pipeline.run(sp.statcast_source(datetime.date(2024, 12, 27), datetime.date(2025, 1, 5)))

    assert stub_fetch == [
        (datetime.date(2024, 12, 27), datetime.date(2024, 12, 30)),
        (datetime.date(2024, 12, 31), datetime.date(2025, 1, 3)),
        (datetime.date(2025, 1, 4), datetime.date(2025, 1, 5)),
    ]


def test_end_date_clamped_to_today(tmp_path, stub_fetch):
    """A season window ending Dec 31 must not fetch dates past today."""
    pipeline = _build_pipeline(tmp_path)
    pipeline.run(sp.statcast_source(
        datetime.date(2026, 8, 1), datetime.date(2026, 12, 31),
        today=datetime.date(2026, 8, 9),
    ))

    assert stub_fetch == [
        (datetime.date(2026, 8, 1), datetime.date(2026, 8, 4)),
        (datetime.date(2026, 8, 5), datetime.date(2026, 8, 8)),
        (datetime.date(2026, 8, 9), datetime.date(2026, 8, 9)),
    ]


@pytest.fixture
def capped_fetch(monkeypatch):
    """Replace _fetch_range with a Savant that has 10 pitches a day and a 25-row cap."""
    calls = []

    def fake(start, end):
        calls.append((start, end))
        days = [start + datetime.timedelta(days=offset) for offset in range((end - start).days + 1)]
        pitches = [f'{day}_{number}' for day in reversed(days) for number in range(10)]
        return pa.table({'game_pk': pitches[:sp.MAX_ROWS]})

    monkeypatch.setattr(sp, 'MAX_ROWS', 25)
    monkeypatch.setattr(sp, '_fetch_range', fake)
    return calls


def test_capped_response_is_split(capped_fetch):
    tables = sp._fetch_complete(datetime.date(2024, 4, 1), datetime.date(2024, 4, 4))

    assert capped_fetch == [
        (datetime.date(2024, 4, 1), datetime.date(2024, 4, 4)),
        (datetime.date(2024, 4, 1), datetime.date(2024, 4, 2)),
        (datetime.date(2024, 4, 3), datetime.date(2024, 4, 4)),
    ]
    # Every pitch once: the cut-off response is not kept.
    pitches = [pitch for table in tables for pitch in table['game_pk'].to_pylist()]
    assert len(pitches) == len(set(pitches)) == 40


def test_capped_single_day_raises(capped_fetch, monkeypatch):
    monkeypatch.setattr(sp, 'MAX_ROWS', 10)
    with pytest.raises(RuntimeError, match='2024-04-01'):
        sp._fetch_complete(datetime.date(2024, 4, 1), datetime.date(2024, 4, 1))


def test_workers_download_at_once_and_keep_date_order(monkeypatch):
    # Passes only if 3 requests are in flight together.
    barrier = threading.Barrier(3, timeout=5)

    def fake(start, end):
        barrier.wait()
        # The earliest chunk finishes last.
        time.sleep(0.02 * (10 - start.day) if start.day < 10 else 0)
        return pa.table({'game_pk': [start.isoformat()]})

    monkeypatch.setattr(sp, '_fetch_range', fake)
    chunks = list(sp._fetch_chunks(datetime.date(2024, 4, 1), datetime.date(2024, 4, 12), workers=3))

    assert [end.day for end, _ in chunks] == [4, 8, 12]
    assert [tables[0]['game_pk'][0].as_py() for _, tables in chunks] == ['2024-04-01', '2024-04-05', '2024-04-09']


def test_failed_request_stops_the_load(tmp_path, monkeypatch):
    def fake(start, end):
        if start.day == 5:
            raise RuntimeError('Savant is down')
        return to_arrow(
            pl.DataFrame({'game_pk': ['1'], 'at_bat_number': ['1'], 'pitch_number': ['1']}), sp.PRIMARY_KEYS
        )

    monkeypatch.setattr(sp, '_fetch_range', fake)
    pipeline = _build_pipeline(tmp_path)
    with pytest.raises(Exception, match='Savant is down'):
        pipeline.run(sp.statcast_source(datetime.date(2024, 4, 1), datetime.date(2024, 4, 30), workers=2))

    # The saved date did not move, so the next run starts over.
    assert 'last_date' not in str(pipeline.state)


@pytest.mark.parametrize('workers', ['0', '-1', 'x'])
def test_workers_must_be_positive(monkeypatch, workers):
    monkeypatch.setattr(sys, 'argv', ['buehrle', 'load', 'statcast-pitches', '--workers', workers])
    with pytest.raises(SystemExit):
        loaders_main.main()


def test_no_fetch_when_start_after_today(tmp_path, stub_fetch):
    """A window entirely in the future fetches nothing."""
    pipeline = _build_pipeline(tmp_path)
    pipeline.run(sp.statcast_source(
        datetime.date(2027, 3, 1), datetime.date(2027, 12, 31),
        today=datetime.date(2026, 8, 9),
    ))
    assert stub_fetch == []


def test_state_advances_to_end_date(tmp_path, stub_fetch):
    pipeline = _build_pipeline(tmp_path)
    pipeline.run(sp.statcast_source(datetime.date(2024, 4, 1), datetime.date(2024, 4, 10)))

    state = pipeline.state['sources']['statcast_source']['resources']['pitches']
    assert state['last_date'] == '2024-04-10'


def test_resumes_from_state_when_update_not_set(tmp_path, stub_fetch):
    pipeline = _build_pipeline(tmp_path)
    pipeline.run(sp.statcast_source(datetime.date(2024, 4, 1), datetime.date(2024, 4, 4)))
    assert len(stub_fetch) == 1

    # The second run starts at the last loaded date, not at start_date.
    pipeline.run(sp.statcast_source(datetime.date(2024, 1, 1), datetime.date(2024, 4, 9)))
    assert stub_fetch[1:] == [
        (datetime.date(2024, 4, 4), datetime.date(2024, 4, 7)),
        (datetime.date(2024, 4, 8), datetime.date(2024, 4, 9)),
    ]


def test_update_flag_bypasses_state(tmp_path, stub_fetch):
    pipeline = _build_pipeline(tmp_path)
    pipeline.run(sp.statcast_source(datetime.date(2024, 4, 1), datetime.date(2024, 4, 4)))
    pipeline.run(sp.statcast_source(
        datetime.date(2024, 3, 28), datetime.date(2024, 4, 4), update=True,
    ))
    assert stub_fetch[1] == (datetime.date(2024, 3, 28), datetime.date(2024, 3, 31))


@responses.activate
def test_main_executes(monkeypatch, fake_make_pipeline):
    responses.add(
        responses.GET, URL,
        body='game_pk,at_bat_number,pitch_number\n1,1,1',
        status=200,
    )

    monkeypatch.setattr(sp, 'make_pipeline', fake_make_pipeline)
    monkeypatch.setattr(sys, 'argv', [
        'buehrle', 'load', 'statcast-pitches',
        '--start-date', '2024-04-01', '--end-date', '2024-04-15', '--full-refresh',
    ])
    loaders_main.main()
