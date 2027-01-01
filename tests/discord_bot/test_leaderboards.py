"""Tests for /leaders: the real dbt metric models and MetricFlow on a tiny DuckDB file."""

import os
import shutil
import subprocess
import sys

import duckdb
import pytest
import yaml

from discord_bot.metrics import MetricLayer
from discord_bot.queries import get_leaders
from discord_bot.replies import leaders_reply
from loaders.dbt_run import DBT_PROJECT_DIR, dbt_env

MODELS = (
    'negro_league_games team_season_leagues league_games batting_season_minimums pitching_season_minimums '
    'batting_seasons pitching_seasons time_spine'
)
IDENTITY = 'fangraphs_id player_name season team league chadwick_person_key bbref_id mlbam_id retro_id'.split()
STATS = {
    'batting': (
        'age g pa ab r h doubles triples hr rbi sb cs bb so tb gdp hbp sh sf ibb woba wrc_plus bwar fwar tob_lg tb_lg'
    ).split(),
    'pitching': 'age w l g gs cg sho sv outs h r er hr bb ibb so hbp bk wp tbf er_lg fip bwar fwar'.split(),
}
FULL_SEASONS = range(1990, 2000)


def batting(fangraphs_id, name, season, team, league, pa, avg, hr=0, ab=None):
    ab = pa if ab is None else ab
    return dict(
        fangraphs_id=fangraphs_id, player_name=name, season=season, team=team, league=league,
        g=1, pa=pa, ab=ab, h=round(ab * avg), hr=hr, bb=0, hbp=0, sf=0, tb=round(ab * avg), tob_lg=0.3, tb_lg=0.4,
    )


def pitching(fangraphs_id, name, season, team, league, w=0, losses=0, outs=0, er=0):
    return dict(
        fangraphs_id=fangraphs_id, player_name=name, season=season, team=team, league=league,
        w=w, l=losses, outs=outs, er=er, er_lg=100.0, g=1,
    )


def team_pitchers():
    """One pitcher per team and season with every decision, which sets the team's games."""
    teams = [(season, 'NYY', 'AL', 162) for season in (*FULL_SEASONS, 2001)]
    # The two pitchers below have 129 of the 2000 Yankees' 162 decisions.
    teams += [(2000, 'NYY', 'AL', 162 - 129)]
    teams += [(2001, 'BOS', 'AL', 162), (2001, 'ATL', 'NL', 162), (1930, 'PHA', 'AL', 154), (1930, 'HOM', 'NNL', 60)]
    return [
        pitching(f'9{season}{team}', f'Staff {team}', season, team, league, w=games, outs=games * 27, er=500)
        for season, team, league, games in teams
    ]


BATTERS = [
    batting('1', 'Career Regular', 2000, 'NYY', 'AL', pa=1600, avg=0.300, hr=40),
    batting('1', 'Career Regular', 2001, 'NYY', 'AL', pa=1600, avg=0.300, hr=40),
    batting('2', 'Part Timer', 2001, 'NYY', 'AL', pa=100, avg=0.500, hr=30),
    batting('3', 'Negro Legend', 1930, 'HOM', 'NNL', pa=2000, avg=0.400, hr=30, ab=1900),
    batting('4', 'Negro Short', 1930, 'HOM', 'NNL', pa=1800, avg=0.450, ab=1700),
    batting('5', 'Two Leagues', 2001, 'BOS', 'AL', pa=300, avg=0.350),
    batting('5', 'Two Leagues', 2001, 'ATL', 'NL', pa=300, avg=0.350),
    # No league on the row: it comes from the team.
    batting('6', 'Short Regular', 2001, 'BOS', None, pa=502, avg=0.320),
    batting('7', 'One Short', 2001, 'BOS', 'AL', pa=501, avg=0.390),
]

PITCHERS = [
    pitching('20', 'Many Decisions', 2000, 'NYY', 'AL', w=90, losses=30, outs=3000, er=300),
    pitching('21', 'Few Decisions', 2000, 'NYY', 'AL', w=9, losses=0, outs=3000, er=200),
]


def mart_columns(kind):
    """Every column of the team seasons mart, from its YAML file."""
    path = DBT_PROJECT_DIR / 'models' / 'marts' / f'{kind}_team_seasons.yml'
    return [column['name'] for column in yaml.safe_load(path.read_text())['models'][0]['columns']]


def create_table(con, kind, rows):
    columns = mart_columns(kind)
    types = {column: 'double' for column in columns} | {column: 'varchar' for column in IDENTITY}
    types['season'] = 'bigint'
    definition = ', '.join(f'"{column}" {types[column]}' for column in columns)
    con.execute(f'create table marts.{kind}_team_seasons ({definition})')
    con.executemany(
        f'insert into marts.{kind}_team_seasons values ({", ".join("?" for _ in columns)})',
        [[row.get(column) for column in columns] for row in rows],
    )


@pytest.fixture(scope='module')
def built(tmp_path_factory):
    """(connection, MetricLayer) on a copy of the dbt project, so the real target/ is left alone."""
    directory = tmp_path_factory.mktemp('leaders')
    project = directory / 'project'
    shutil.copytree(DBT_PROJECT_DIR, project, ignore=shutil.ignore_patterns('target', 'logs', 'tmp'))
    database = directory / 'buehrle.duckdb'

    con = duckdb.connect(str(database))
    con.execute('create schema marts')
    create_table(con, 'batting', BATTERS)
    create_table(con, 'pitching', PITCHERS + team_pitchers())
    # The season marts also join positions and awards. These tests need neither.
    con.execute('create schema intermediate')
    con.execute(
        'create table intermediate.int_player_positions '
        '(grain varchar, bbref_id varchar, season bigint, team varchar, pos varchar)'
    )
    con.execute('create table intermediate.int_player_awards (bbref_id varchar, season bigint, awards varchar)')
    con.close()

    with pytest.MonkeyPatch.context() as patch:
        # Also overrides a BUEHRLE_BACKEND=ducklake from the repo's .env.
        patch.setenv('BUEHRLE_BACKEND', 'duckdb')
        patch.setenv('BUEHRLE_DB', str(database))
        # MetricLayer writes these. The context restores them afterwards.
        patch.setenv('DBT_PROJECT_DIR', str(project))
        patch.setenv('DBT_PROFILES_DIR', str(project))
        for command in ('seed', 'run'):
            subprocess.run(
                [sys.executable, '-m', 'dbt.cli.main', command, '--select', *MODELS.split()],
                env=os.environ.copy(), cwd=project, check=True, capture_output=True,
            )
        with pytest.MonkeyPatch.context() as environment:
            # MetricLayer writes to os.environ. Setting each variable first lets the context restore it.
            for name, value in dbt_env().items():
                environment.setenv(name, value)
            layer = MetricLayer(project)

    con = duckdb.connect(str(database), read_only=True)
    yield con, layer
    con.close()


def leaders(built, stat_text, single_season=False, years=(1930, 2001), limit=25):
    con, layer = built
    stat = layer.catalog.find(stat_text)
    rows = get_leaders(con, stat, layer.sql(stat, single_season, *years), single_season, *years, limit)
    return [row for row in rows if not row['player_name'].startswith('Staff')]


def names(rows):
    return [row['player_name'] for row in rows]


def test_every_planned_stat_has_a_metric(built):
    stats = built[1].catalog.stats

    assert sum(stat.kind == 'batting' for stat in stats) == 22
    assert sum(stat.kind == 'pitching' for stat in stats) == 23


@pytest.mark.parametrize(
    ('text', 'metric'),
    [
        ('hr', 'batting_hr'), ('Homers', 'batting_hr'), ('home runs', 'batting_hr'),
        ('home runs allowed', 'pitching_hr'), ('strikeouts', 'batting_so'), ('walks', 'batting_bb'),
        ('war', 'batting_bwar'), ('pitching war', 'pitching_bwar'), ('wins', 'pitching_w'),
        ('pitching_era', 'pitching_era'),
    ],
)
def test_aliases(built, text, metric):
    assert built[1].catalog.find(text).metric == metric


def test_suggestions(built):
    catalog = built[1].catalog

    labels = [stat.label for stat in catalog.search('homers')]
    assert labels[:2] == ['Home runs (batting)', 'Home runs allowed (pitching)']
    assert len(catalog.search('')) == 25
    assert catalog.search('zzz') == []


def test_counting_stat_has_no_minimum_and_ties_share_a_rank(built):
    rows = leaders(built, 'hr')[:3]

    assert names(rows) == ['Career Regular', 'Negro Legend', 'Part Timer']
    assert [row['rank'] for row in rows] == [1, 2, 2]
    assert [row['value'] for row in rows] == [80, 30, 30]


def test_all_time_minimum_and_negro_league_exception(built):
    # Negro Legend has 1,900 AB in the Negro Leagues; Negro Short has only 1,700.
    assert names(leaders(built, 'avg')) == ['Negro Legend', 'Career Regular']


def test_one_year_uses_the_league_minimum(built):
    rows = leaders(built, 'avg', years=(2001, 2001))

    # 502 PA for 162 games. Two Leagues has 300 in each league, 600 in all.
    assert names(rows) == ['Two Leagues', 'Short Regular', 'Career Regular']


def test_negro_league_season_uses_published_games(built):
    # MLB's 1930 NNL value is 75 games (233 PA), not the 60 in this data.
    assert names(leaders(built, 'avg', years=(1930, 1930))) == ['Negro Short', 'Negro Legend']


def test_range_adds_up_season_minimums(built):
    # 2000 and 2001 need 1,004 PA.
    assert names(leaders(built, 'avg', years=(2000, 2001))) == ['Career Regular']


def test_single_season(built):
    rows = leaders(built, 'avg', single_season=True)

    assert names(rows)[:3] == ['Negro Short', 'Negro Legend', 'Two Leagues']
    assert 'Part Timer' not in names(rows) and 'One Short' not in names(rows)
    assert (rows[0]['season'], rows[0]['playing_time']) == (1930, 1800)


def test_era_is_lowest_first(built):
    assert names(leaders(built, 'era'))[:2] == ['Few Decisions', 'Many Decisions']


def test_win_percentage_needs_decisions_all_time_and_innings_for_one_year(built):
    assert 'Few Decisions' not in names(leaders(built, 'wl%'))
    assert 'Many Decisions' in names(leaders(built, 'wl%'))
    assert names(leaders(built, 'wl%', years=(2000, 2000))) == ['Few Decisions', 'Many Decisions']


def test_limit(built):
    reply = leaders_reply(*built, 'hr', limit=2)

    assert 'Career Regular' in reply and 'Negro Legend' in reply and 'Part Timer' not in reply


def test_reply_for_all_time_rate_stat(built):
    reply = leaders_reply(*built, 'avg')

    assert reply.startswith('**AVG (batting) - all-time**')
    assert 'Negro Legend' in reply and '.400' in reply and '2000' in reply
    assert reply.endswith('Minimum: 3,000 PA, or 1,800 AB in the Negro Leagues.')


def test_reply_years(built):
    one_year = leaders_reply(*built, 'hr', from_year=2001)
    assert one_year.startswith('**Home runs (batting) - 2001**')
    assert 'Negro Legend' not in one_year

    assert leaders_reply(*built, 'hr', to_year=1999).startswith('**Home runs (batting) - 1930-1999**')
    assert leaders_reply(*built, 'avg', from_year=2000, to_year=2001).endswith(
        'Minimum: 1,004 PA (AL/NL; varies by league).'
    )
    assert leaders_reply(*built, 'hr', from_year=2001, to_year=2000) == 'from_year must not be after to_year.'
    assert leaders_reply(*built, 'hr', from_year=1800).startswith('No data for those years.')


def test_reply_for_unknown_stat(built):
    assert leaders_reply(*built, 'home').startswith('Unknown stat. Did you mean: Home runs (batting)')
    assert leaders_reply(*built, 'zzz') == 'Unknown stat. Pick one from the list.'
