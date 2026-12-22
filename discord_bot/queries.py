"""SQL and name matching for the Discord bot. No Discord code here."""

from dataclasses import dataclass

MAX_PLAYERS = 10
MAX_LEADERS = 25

# All-time minimums for rate stats (Baseball-Reference), and MLB's exception for
# players with that much time in the Negro Leagues.
PA_CAP, OUTS_CAP, DECISIONS_MINIMUM = 3000, 1000 * 3, 100
NEGRO_LEAGUE_AB, NEGRO_LEAGUE_OUTS = 1800, 600 * 3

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


def get_season_range(con, kind: str) -> tuple[int, int]:
    if kind not in KINDS:
        raise ValueError(f'Unknown kind: {kind}')
    return con.execute(f'select min(season), max(season) from marts.{kind}_seasons').fetchone()


def get_range_minimum(con, kind: str, from_year: int, to_year: int) -> int:
    """PA (batting) or outs (pitching) that the AL/NL seasons in a range add up to."""
    column = {'batting': 'pa_minimum', 'pitching': 'outs_minimum'}[kind]
    return con.execute(
        f"select coalesce(sum({column}), 0) from marts.league_games "
        "where league = 'MLB' and season between ? and ?",
        [from_year, to_year],
    ).fetchone()[0]


def get_leaders(
    con, stat, metric_sql: str, single_season: bool, from_year: int, to_year: int, limit: int
) -> list[dict]:
    """Ranked rows for a leaderboard.

    stat is a metrics.Stat and metric_sql is its SQL from MetricFlow. Rows have
    rank, player_name, first_season, last_season, value, and playing_time (PA, or
    outs for pitching; None for a counting stat).
    """
    kind = stat.kind
    cap, exception = {'batting': (PA_CAP, NEGRO_LEAGUE_AB), 'pitching': (OUTS_CAP, NEGRO_LEAGUE_OUTS)}[kind]
    playing_time, over_mlb, negro = {
        'batting': ('batting_pa', 'batting_pa_minimum_over_mlb', 'batting_negro_league_ab'),
        'pitching': ('pitching_outs', 'pitching_outs_minimum_over_mlb', 'pitching_negro_league_outs'),
    }[kind]
    season = stat.season_column

    parameters = {'from_year': from_year, 'to_year': to_year}
    qualified = 'true'
    if stat.minimum and single_season:
        # One season: the player's own minimum is the AL/NL one plus the adjustment.
        column = {'batting': 'pa_minimum', 'pitching': 'outs_minimum'}[kind]
        qualified = f"""
            {playing_time} >= {over_mlb} + (
                select {column} from marts.league_games
                where league = 'MLB' and league_games.season = metric_rows.{season}
            )
        """
    elif stat.minimum:
        parameters['range_minimum'] = get_range_minimum(con, kind, from_year, to_year)
        required = f'least({cap}, $range_minimum + {over_mlb})'
        if stat.minimum == 'decisions':
            # Below the cap, W-L% uses innings like other rate stats.
            qualified = f"""
                case when {required} = {cap} then pitching_w + pitching_l >= {DECISIONS_MINIMUM}
                else {playing_time} >= {required} end
            """
        else:
            qualified = f"""
                {playing_time} >= {required}
                or ({required} = {cap} and {negro} >= {exception})
            """

    season_column = f', metric_rows.{season} as season' if single_season else ''
    season_match = f'and metric_rows.{season} = names.season' if single_season else ''
    names_season = ', season' if single_season else ''
    direction = 'asc' if stat.ascending else 'desc'
    time_column = f'metric_rows.{playing_time}' if stat.minimum else 'null'

    return _rows(
        con,
        f"""
        with metric_rows as ({metric_sql.strip().rstrip(';')}),
        names as (
            select
                fangraphs_id{names_season},
                max(player_name) as player_name,
                min(season) as first_season,
                max(season) as last_season
            from marts.{kind}_seasons as seasons
            where seasons.season between $from_year and $to_year
            group by fangraphs_id{names_season}
        ),
        ranked as (
            select
                names.player_name,
                names.first_season,
                names.last_season,
                metric_rows.player as fangraphs_id,
                metric_rows.{stat.metric} as value,
                {time_column} as playing_time
                {season_column}
            from metric_rows
            join names on metric_rows.player = names.fangraphs_id {season_match}
            where metric_rows.{stat.metric} is not null and ({qualified})
        )
        select
            -- Round so that float noise does not split a tie.
            rank() over (order by round(value, 9) {direction}) as rank,
            *
        from ranked
        order by rank, player_name, fangraphs_id, first_season
        limit {min(max(int(limit), 1), MAX_LEADERS)}
        """,
        parameters,
    )
