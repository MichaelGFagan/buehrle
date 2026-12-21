"""Tests for discord_bot/queries.py, format.py, and replies.py on a small in-memory DuckDB."""

import duckdb
import pytest

from discord_bot.format import MESSAGE_LIMIT, format_player_list, split_long_message
from discord_bot.queries import find_players
from discord_bot.replies import player_reply, stats_reply

BATTING_STATS = ('g', 'pa', 'hr', 'avg', 'obp', 'slg', 'wrc_plus', 'bwar', 'fwar')
PITCHING_STATS = ('g', 'ip', 'k_9', 'bb_9', 'h_9', 'era', 'era_plus', 'fip', 'bwar', 'fwar')


@pytest.fixture
def con():
    connection = duckdb.connect()
    connection.execute('create schema marts')
    for kind, stats in (('batting', BATTING_STATS), ('pitching', PITCHING_STATS)):
        stat_columns = ', '.join(f'{stat} double' for stat in stats)
        connection.execute(
            f'create table marts.{kind}_careers (fangraphs_id varchar, player_name varchar, '
            f'first_season bigint, last_season bigint, {stat_columns})'
        )
        connection.execute(
            f'create table marts.{kind}_seasons (fangraphs_id varchar, player_name varchar, '
            f'season bigint, team varchar, {stat_columns})'
        )
        connection.execute(
            f'create table marts.{kind}_team_seasons (fangraphs_id varchar, season bigint, team varchar)'
        )
    yield connection
    connection.close()


def add_player(con, kind, fangraphs_id, name, seasons, fwar=1.0):
    """seasons is a list of (season, [teams])."""
    stats = BATTING_STATS if kind == 'batting' else PITCHING_STATS
    values = [fwar if stat == 'fwar' else 0.3 for stat in stats]
    marks = ', '.join('?' for _ in values)
    years = [season for season, _ in seasons]
    con.execute(
        f'insert into marts.{kind}_careers values (?, ?, ?, ?, {marks})',
        [fangraphs_id, name, min(years), max(years), *values],
    )
    for season, teams in seasons:
        total_team = teams[0] if len(teams) == 1 else f'{len(teams)}TM'
        con.execute(
            f'insert into marts.{kind}_seasons values (?, ?, ?, ?, {marks})',
            [fangraphs_id, name, season, total_team, *values],
        )
        for team in teams:
            con.execute(f'insert into marts.{kind}_team_seasons values (?, ?, ?)', [fangraphs_id, season, team])


def names(con, text):
    return [player.player_name for player in find_players(con, text)[0]]


@pytest.fixture
def named(con):
    add_player(con, 'batting', '1', 'Mike Trout', [(2012, ['LAA'])], fwar=80)
    add_player(con, 'batting', '2', 'Ken Griffey', [(1975, ['CIN'])], fwar=30)
    add_player(con, 'batting', '3', 'Ken Griffey Jr.', [(1990, ['SEA'])], fwar=70)
    add_player(con, 'batting', '4', 'Martín Dihigo', [(1930, ['CSE'])], fwar=5)
    return con


@pytest.mark.parametrize('text', ['trout', 'MIKE TROUT', 'mike', 'trou', 'trout mike'])
def test_match_finds_trout(named, text):
    assert names(named, text) == ['Mike Trout']


@pytest.mark.parametrize('text', ['rout', 'trotu', '', ' . '])
def test_no_match(named, text):
    assert names(named, text) == []


def test_match_ignores_accents(named):
    assert names(named, 'dihigo') == ['Martín Dihigo']
    assert names(named, 'martin') == ['Martín Dihigo']


def test_suffix_and_periods(named):
    assert names(named, 'griffey') == ['Ken Griffey Jr.', 'Ken Griffey']
    assert names(named, 'griffey jr') == ['Ken Griffey Jr.']
    assert names(named, 'griffey jr.') == ['Ken Griffey Jr.']


def test_two_way_player_shows_once_and_sorts_by_total_fwar(con):
    add_player(con, 'batting', '1', 'Will Smith', [(2019, ['ATL'])], fwar=10)
    add_player(con, 'batting', '2', 'Will Smith', [(2015, ['MIL'])], fwar=1)
    add_player(con, 'pitching', '2', 'Will Smith', [(2012, ['KCR']), (2015, ['MIL'])], fwar=20)

    players, match_count = find_players(con, 'will smith')

    assert match_count == 2
    assert [player.fangraphs_id for player in players] == ['2', '1']
    assert players[0].total_fwar == 21
    assert players[0].teams == ['KCR', 'MIL']
    assert (players[0].first_season, players[0].last_season) == (2012, 2015)


def test_player_list_caps_at_ten(con):
    for number in range(12):
        add_player(con, 'batting', str(number), f'John Smith{number}', [(2000, ['NYY'])], fwar=number)

    reply = player_reply(con, 'john')

    assert 'Showing 10 of 12 matches.' in reply
    assert 'John Smith11' in reply
    assert 'ID 0\n' not in reply


def test_longest_player_list_fits_in_one_message(con):
    teams = [f'T{number:02}' for number in range(14)]
    for number in range(10):
        add_player(con, 'batting', f'101000{number}', 'Christopher Longname-Surname Jr.', [(1920, teams)])

    assert len(format_player_list(*find_players(con, 'christopher'))) < MESSAGE_LIMIT


def test_digits_are_an_id(con):
    add_player(con, 'batting', '19755', 'Shohei Ohtani', [(2018, ['LAA'])])

    assert 'Shohei Ohtani - batting (ID 19755)' in stats_reply(con, 'batting', ' 19755 ')
    assert stats_reply(con, 'batting', '999') == 'No player found.'


def test_ambiguous_name_shows_list(named):
    reply = stats_reply(named, 'batting', 'griffey')

    assert 'ID 2' in reply and 'ID 3' in reply
    assert 'AVG' not in reply


def test_long_career_is_one_message(con):
    add_player(con, 'batting', '1', 'Long Career', [(year, ['CHW']) for year in range(1990, 2017)])

    reply = stats_reply(con, 'batting', 'long')

    assert '1990' in reply and '2016' in reply
    assert 'Career' in reply
    assert split_long_message(reply) == (reply, None)


def test_message_over_the_limit_becomes_a_file():
    message = '**Title**\n```\n' + 'x' * MESSAGE_LIMIT + '\n```'

    content, file_text = split_long_message(message)

    assert content == '**Title**'
    assert file_text == 'Title\n' + 'x' * MESSAGE_LIMIT


def test_one_season_has_no_career_row(con):
    add_player(con, 'batting', '1', 'Mike Trout', [(2012, ['LAA']), (2013, ['LAA'])])

    reply = stats_reply(con, 'batting', 'trout', 2013)

    assert '2013' in reply and '2012' not in reply
    assert 'Career' not in reply
    assert '.300' in reply


def test_total_row_for_traded_player(con):
    add_player(con, 'pitching', '1', 'Traded Pitcher', [(2017, ['DET', 'HOU'])])

    reply = stats_reply(con, 'pitching', 'traded')

    assert '2TM' in reply
    assert 'DET' not in reply
    assert 'SO/9' in reply and 'ERA+' in reply


def test_missing_stats_messages(con):
    add_player(con, 'pitching', '1', 'Only Pitcher', [(2017, ['DET'])])

    assert stats_reply(con, 'batting', 'pitcher') == 'No batting stats for Only Pitcher.'
    assert stats_reply(con, 'pitching', 'pitcher', 2001) == 'Only Pitcher did not pitch in 2001.'
