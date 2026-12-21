"""SQL and name matching for the Discord bot. No Discord code here."""

from dataclasses import dataclass

MAX_PLAYERS = 10

# Table names come from this dict only, never from user input.
KINDS = ('batting', 'pitching')

_CAREERS = """
    select fangraphs_id, player_name, first_season, last_season, fwar from marts.batting_careers
    union all
    select fangraphs_id, player_name, first_season, last_season, fwar from marts.pitching_careers
"""

_PLAYERS = f"""
    select
        fangraphs_id,
        max(player_name) as player_name,
        min(first_season) as first_season,
        max(last_season) as last_season,
        coalesce(sum(fwar), 0) as total_fwar
    from ({_CAREERS})
    group by fangraphs_id
"""


@dataclass
class Player:
    fangraphs_id: str
    player_name: str
    first_season: int
    last_season: int
    total_fwar: float
    teams: list[str]


def _normalize_sql(expression: str) -> str:
    """Lower case, no accents, no periods."""
    return f"replace(lower(strip_accents({expression})), '.', '')"


def _rows(con, sql: str, parameters=None) -> list[dict]:
    cursor = con.execute(sql, parameters)
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _teams(con, fangraphs_ids: list[str]) -> dict[str, list[str]]:
    """Teams for each player, in the order the player first played for them."""
    rows = _rows(
        con,
        """
        select fangraphs_id, team
        from (
            select fangraphs_id, team, season from marts.batting_team_seasons
            union all
            select fangraphs_id, team, season from marts.pitching_team_seasons
        )
        where list_contains($ids, fangraphs_id) and team is not null
        group by fangraphs_id, team
        order by fangraphs_id, min(season), team
        """,
        {'ids': fangraphs_ids},
    )
    teams: dict[str, list[str]] = {}
    for row in rows:
        teams.setdefault(row['fangraphs_id'], []).append(row['team'])
    return teams


def _to_players(con, rows: list[dict]) -> list[Player]:
    if not rows:
        return []
    teams = _teams(con, [row['fangraphs_id'] for row in rows])
    return [
        Player(
            fangraphs_id=row['fangraphs_id'],
            player_name=row['player_name'],
            first_season=row['first_season'],
            last_season=row['last_season'],
            total_fwar=row['total_fwar'],
            teams=teams.get(row['fangraphs_id'], []),
        )
        for row in rows
    ]


def find_players(con, name: str) -> tuple[list[Player], int]:
    """Players where each input word starts a word of the name.

    Returns up to MAX_PLAYERS players (highest total fWAR first) and the total
    number of matches.
    """
    # Normalize the input in SQL too, so both sides follow the same rules.
    normalized = con.execute(f'select {_normalize_sql("$name")}', {'name': name}).fetchone()[0]
    words = normalized.split()
    if not words:
        return [], 0

    rows = _rows(
        con,
        f"""
        with players as ({_PLAYERS}),
        named as (
            select *, string_split({_normalize_sql('player_name')}, ' ') as name_words
            from players
        )
        select *, count(*) over () as match_count
        from named
        where len(list_filter(
            $words,
            lambda word: len(list_filter(name_words, lambda name_word: starts_with(name_word, word))) = 0
        )) = 0
        order by total_fwar desc, player_name, fangraphs_id
        limit {MAX_PLAYERS}
        """,
        {'words': words},
    )
    match_count = rows[0]['match_count'] if rows else 0
    return _to_players(con, rows), match_count


def get_player(con, fangraphs_id: str) -> Player | None:
    rows = _rows(
        con,
        f'select * from ({_PLAYERS}) where fangraphs_id = $id',
        {'id': fangraphs_id},
    )
    players = _to_players(con, rows)
    return players[0] if players else None


def get_season_rows(con, kind: str, fangraphs_id: str, season: int | None = None) -> list[dict]:
    """One row per season. A player with several teams gets one total row."""
    if kind not in KINDS:
        raise ValueError(f'Unknown kind: {kind}')
    return _rows(
        con,
        f"""
        select * from marts.{kind}_seasons
        where fangraphs_id = $id and ($season is null or season = $season)
        order by season
        """,
        {'id': fangraphs_id, 'season': season},
    )


def get_career_row(con, kind: str, fangraphs_id: str) -> dict | None:
    if kind not in KINDS:
        raise ValueError(f'Unknown kind: {kind}')
    rows = _rows(con, f'select * from marts.{kind}_careers where fangraphs_id = $id', {'id': fangraphs_id})
    return rows[0] if rows else None
