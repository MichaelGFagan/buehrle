"""Turns a command's input into the messages to send. No Discord code here."""

from discord_bot.format import format_player_list, format_stat_pages
from discord_bot.queries import find_players, get_career_row, get_player, get_season_rows

_VERBS = {'batting': 'bat', 'pitching': 'pitch'}


def player_reply(con, name: str) -> list[str]:
    players, match_count = find_players(con, name)
    return [format_player_list(players, match_count)]


def stats_reply(con, kind: str, name_or_id: str, season: int | None = None) -> list[str]:
    """Pages for /batting and /pitching. Digits only means a FanGraphs ID."""
    name_or_id = name_or_id.strip()
    if name_or_id.isascii() and name_or_id.isdigit():
        player = get_player(con, name_or_id)
    else:
        players, match_count = find_players(con, name_or_id)
        if match_count > 1:
            return [format_player_list(players, match_count)]
        player = players[0] if players else None

    if player is None:
        return ['No player found.']

    career_row = get_career_row(con, kind, player.fangraphs_id)
    if career_row is None:
        return [f'No {kind} stats for {player.player_name}.']

    season_rows = get_season_rows(con, kind, player.fangraphs_id, season)
    if not season_rows:
        when = f' in {season}' if season is not None else ''
        return [f'{player.player_name} did not {_VERBS[kind]}{when}.']

    title = f'{player.player_name} - {kind} (ID {player.fangraphs_id})'
    return format_stat_pages(title, kind, season_rows, career_row if season is None else None)
