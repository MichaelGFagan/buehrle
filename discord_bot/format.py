"""Text tables for Discord messages. No Discord code here."""

MESSAGE_LIMIT = 2000


def _count(value) -> str:
    return '-' if value is None else f'{value:.0f}'


def _rate(value) -> str:
    """Three decimals, no leading zero: .312"""
    if value is None:
        return '-'
    text = f'{value:.3f}'
    return text[1:] if text.startswith('0.') else text


def _one_decimal(value) -> str:
    return '-' if value is None else f'{value:.1f}'


def _two_decimals(value) -> str:
    return '-' if value is None else f'{value:.2f}'


# (header, mart column, formatter)
COLUMNS = {
    'batting': (
        ('G', 'g', _count),
        ('PA', 'pa', _count),
        ('HR', 'hr', _count),
        ('AVG', 'avg', _rate),
        ('OBP', 'obp', _rate),
        ('SLG', 'slg', _rate),
        ('wRC+', 'wrc_plus', _count),
        ('bWAR', 'bwar', _one_decimal),
        ('fWAR', 'fwar', _one_decimal),
    ),
    'pitching': (
        ('G', 'g', _count),
        ('IP', 'ip', _one_decimal),
        ('SO/9', 'k_9', _one_decimal),
        ('BB/9', 'bb_9', _one_decimal),
        ('H/9', 'h_9', _one_decimal),
        ('ERA', 'era', _two_decimals),
        ('ERA+', 'era_plus', _count),
        ('FIP', 'fip', _two_decimals),
        ('bWAR', 'bwar', _one_decimal),
        ('fWAR', 'fwar', _one_decimal),
    ),
}


def format_player_list(players: list, match_count: int) -> str:
    if not players:
        return 'No player found.'

    header = f'Showing {len(players)} of {match_count} matches.' if match_count > len(players) else ''
    blocks = [
        f'{player.player_name} ({player.first_season}-{player.last_season})  ID {player.fangraphs_id}\n'
        f'  {", ".join(player.teams)}'
        for player in players
    ]
    body = '\n'.join(blocks)
    return f'{header}\n```\n{body}\n```'.strip()


def format_stat_table(title: str, kind: str, season_rows: list[dict], career_row: dict | None) -> str:
    """Every season in one table, with the career row at the bottom."""
    columns = COLUMNS[kind]
    header = ['Year', 'Team'] + [name for name, _, _ in columns]

    def cells(row: dict, year: str, team: str) -> list[str]:
        return [year, team] + [formatter(row[column]) for _, column, formatter in columns]

    seasons = [cells(row, str(row['season']), row['team'] or '-') for row in season_rows]
    career = cells(career_row, 'Career', '') if career_row else None

    everything = [header, *seasons] + ([career] if career else [])
    widths = [max(len(line[index]) for line in everything) for index in range(len(header))]

    def line(values: list[str]) -> str:
        left = [value.ljust(width) for value, width in zip(values[:2], widths[:2])]
        right = [value.rjust(width) for value, width in zip(values[2:], widths[2:])]
        return ' '.join(left + right).rstrip()

    lines = [line(header)] + [line(values) for values in seasons]
    if career:
        lines += ['-' * len(line(header)), line(career)]
    body = '\n'.join(lines)
    return f'**{title}**\n```\n{body}\n```'


def _innings(outs) -> str:
    """Outs as innings in baseball notation: 664 is 221.1"""
    return '-' if outs is None else f'{int(outs) // 3}.{int(outs) % 3}'


_LEADER_FORMATS = {
    'count': _count,
    'rate3': _rate,
    'one_decimal': _one_decimal,
    'two_decimals': _two_decimals,
    'innings': _innings,
}


def format_leaders(title: str, stat, rows: list[dict], single_season: bool, minimum: str | None) -> str:
    """A ranked table. A rate stat also shows PA or IP, and the minimum below."""
    header = ['#', 'Player', 'Year' if single_season else 'Years', stat.label.rsplit(' (', 1)[0]]
    time_format = _count if stat.kind == 'batting' else _innings
    if stat.minimum:
        header.append('PA' if stat.kind == 'batting' else 'IP')

    table = [header]
    for row in rows:
        first, last = row['first_season'], row['last_season']
        years = str(first) if first == last else f'{first}-{last}'
        cells = [str(row['rank']), row['player_name'], years, _LEADER_FORMATS[stat.format](row['value'])]
        if stat.minimum:
            cells.append(time_format(row['playing_time']))
        table.append(cells)

    widths = [max(len(line[index]) for line in table) for index in range(len(header))]

    def line(values: list[str]) -> str:
        cells = [
            value.ljust(width) if index in (1, 2) else value.rjust(width)
            for index, (value, width) in enumerate(zip(values, widths))
        ]
        return ' '.join(cells).rstrip()

    body = '\n'.join(line(values) for values in table)
    footer = f'\n{minimum}' if minimum else ''
    return f'**{title}**\n```\n{body}\n```{footer}'


def split_long_message(message: str) -> tuple[str, str | None]:
    """A message over the limit becomes its title plus the text of a .txt file."""
    if len(message) <= MESSAGE_LIMIT:
        return message, None
    title = message.split('\n', 1)[0]
    file_text = message.replace('**', '').replace('```\n', '').replace('\n```', '')
    return title, file_text
