"""Turns a command's input into the message to send. No Discord code here."""

from discord_bot.format import format_leaders, format_player_list, format_stat_table
from discord_bot.queries import (
    DECISIONS_MINIMUM,
    NEGRO_LEAGUE_AB,
    NEGRO_LEAGUE_OUTS,
    OUTS_CAP,
    PA_CAP,
    find_players,
    get_career_row,
    get_leaders,
    get_player,
    get_range_minimum,
    get_season_range,
    get_season_rows,
)

_VERBS = {'batting': 'bat', 'pitching': 'pitch'}


def player_reply(con, name: str) -> str:
    players, match_count = find_players(con, name)
    return format_player_list(players, match_count)


def stats_reply(con, kind: str, name_or_id: str, season: int | None = None) -> str:
    """Message for /batting and /pitching. Digits only means a FanGraphs ID."""
    name_or_id = name_or_id.strip()
    if name_or_id.isascii() and name_or_id.isdigit():
        player = get_player(con, name_or_id)
    else:
        players, match_count = find_players(con, name_or_id)
        if match_count > 1:
            return format_player_list(players, match_count)
        player = players[0] if players else None

    if player is None:
        return 'No player found.'

    career_row = get_career_row(con, kind, player.fangraphs_id)
    if career_row is None:
        return f'No {kind} stats for {player.player_name}.'

    season_rows = get_season_rows(con, kind, player.fangraphs_id, season)
    if not season_rows:
        when = f' in {season}' if season is not None else ''
        return f'{player.player_name} did not {_VERBS[kind]}{when}.'

    title = f'{player.player_name} - {kind} (ID {player.fangraphs_id})'
    return format_stat_table(title, kind, season_rows, career_row if season is None else None)


def _minimum_text(con, stat, single_season: bool, from_year: int, to_year: int) -> str | None:
    if not stat.minimum:
        return None
    batting = stat.kind == 'batting'
    if single_season:
        return f'Minimum: {"3.1 PA" if batting else "1 IP"} per league game.'

    total = get_range_minimum(con, stat.kind, from_year, to_year)
    cap = PA_CAP if batting else OUTS_CAP
    if total < cap:
        amount = f'{total:,} PA' if batting else f'{total // 3:,} IP'
        return f'Minimum: {amount} (AL/NL; varies by league).'
    if stat.minimum == 'decisions':
        return f'Minimum: {DECISIONS_MINIMUM} decisions.'
    if batting:
        return f'Minimum: {PA_CAP:,} PA, or {NEGRO_LEAGUE_AB:,} AB in the Negro Leagues.'
    return f'Minimum: {OUTS_CAP // 3:,} IP, or {NEGRO_LEAGUE_OUTS // 3:,} IP in the Negro Leagues.'


def leaders_reply(
    con,
    layer,
    stat_text: str,
    mode: str = 'total',
    from_year: int | None = None,
    to_year: int | None = None,
    limit: int = 10,
) -> str:
    """Message for /leaders. layer is a metrics.MetricLayer."""
    stat = layer.catalog.find(stat_text)
    if stat is None:
        suggestions = ', '.join(stat.label for stat in layer.catalog.search(stat_text)[:5])
        return 'Unknown stat.' + (f' Did you mean: {suggestions}?' if suggestions else ' Pick one from the list.')

    first_season, last_season = get_season_range(con, stat.kind)
    if from_year is not None and to_year is None:
        to_year = from_year
    if from_year is not None and to_year < from_year:
        return 'from_year must not be after to_year.'
    start = first_season if from_year is None else max(from_year, first_season)
    end = last_season if to_year is None else min(to_year, last_season)
    if start > end:
        return f'No data for those years. The {stat.kind} data covers {first_season}-{last_season}.'

    single_season = mode == 'single season'
    metric_sql = layer.sql(stat, single_season, start, end)
    rows = get_leaders(con, stat, metric_sql, single_season, start, end, limit)

    all_years = (start, end) == (first_season, last_season)
    years = str(start) if start == end else f'{start}-{end}'
    if single_season:
        period = 'single season' + ('' if all_years else f', {years}')
    else:
        period = 'all-time' if all_years else years
    title = f'{stat.label} - {period}'

    minimum = _minimum_text(con, stat, single_season, start, end)
    if not rows:
        return f'No players found for {title}.' + (f' {minimum}' if minimum else '')
    return format_leaders(title, stat, rows, single_season, minimum)
