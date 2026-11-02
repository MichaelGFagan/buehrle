"""Validate the data dictionary and render it as Markdown.

Usage:
    uv run python docs/data_dictionary/build.py            # validate, write stats.md
    uv run python docs/data_dictionary/build.py --check    # validate only (exit 1 on problems)
"""

import argparse
import re
import sys
from pathlib import Path

import yaml

HERE = Path(__file__).parent
YAML_PATH = HERE / 'stats.yml'
MARKDOWN_PATH = HERE / 'stats.md'

COLUMN_NAME = re.compile(r'^[a-z][a-z0-9_]*$')
SOURCE_REF = re.compile(r'^[a-z0-9_]+\.[a-z0-9_]+\.[a-z0-9_]+$')
REQUIRED_STAT_FIELDS = ('abbr', 'name', 'definition', 'format', 'category', 'sources')
REQUIRED_IDENTIFIER_FIELDS = ('name', 'definition', 'format', 'sources')
ROLES = {'batting', 'pitching', 'fielding'}


def load(path: Path = YAML_PATH) -> dict:
    with open(path) as file:
        return yaml.safe_load(file)


def validate(dictionary: dict) -> list[str]:
    problems: list[str] = []
    formats = dictionary.get('formats', {})
    stats = dictionary.get('stats', {})
    identifiers = dictionary.get('identifiers', {})

    overlap = set(stats) & set(identifiers)
    for key in sorted(overlap):
        problems.append(f'{key}: appears in both stats and identifiers')

    for section, required in (('stats', REQUIRED_STAT_FIELDS), ('identifiers', REQUIRED_IDENTIFIER_FIELDS)):
        for key, entry in dictionary.get(section, {}).items():
            where = f'{section}.{key}'
            if not COLUMN_NAME.match(key):
                problems.append(f'{where}: column name must be lowercase snake_case')
            for field in required:
                if field not in entry:
                    problems.append(f'{where}: missing {field}')
            if entry.get('format') not in formats:
                problems.append(f'{where}: unknown format {entry.get("format")!r}')
            for ref in entry.get('sources', []):
                if not SOURCE_REF.match(ref):
                    problems.append(f'{where}: source {ref!r} is not <schema>.<table>.<column>')
            if not set(entry.get('points_in', [])) <= set(entry.get('sources', [])):
                problems.append(f'{where}: points_in must be a subset of sources')
            if entry.get('points_in') and not str(entry.get('format')).startswith('pct'):
                problems.append(f'{where}: points_in only makes sense for percentage formats')
            for other in entry.get('distinct_from', []):
                if other not in stats:
                    problems.append(f'{where}: distinct_from {other!r} is not a stat')
            roles = set(entry.get('roles', []))
            if not roles <= ROLES:
                problems.append(f'{where}: unknown roles {sorted(roles - ROLES)}')
            url = entry.get('url')
            if url is not None and not url.startswith('https://'):
                problems.append(f'{where}: url must be https')
            if section == 'stats' and not url and entry.get('category') != 'context':
                problems.append(f'{where}: missing url')

    # A raw source column should map to one dictionary entry, since a column
    # that feeds two entries means two names for the same thing.
    seen: dict[str, str] = {}
    for section in ('stats', 'identifiers'):
        for key, entry in dictionary.get(section, {}).items():
            for ref in entry.get('sources', []):
                if ref in seen and seen[ref] != key:
                    problems.append(f'{ref}: mapped to both {seen[ref]} and {key}')
                seen.setdefault(ref, key)

    for key, family in dictionary.get('families', {}).items():
        for field in ('description', 'pattern', 'sources', 'status'):
            if field not in family:
                problems.append(f'families.{key}: missing {field}')

    return problems


def _cell(text: str) -> str:
    return str(text).replace('|', '\\|').replace('\n', ' ')


def render_markdown(dictionary: dict) -> str:
    lines = [
        '# Data dictionary',
        '',
        'Generated from `stats.yml` by `build.py`. Do not edit by hand.',
        '',
        '## Display formats',
        '',
        '| Format | Example | Description |',
        '|---|---|---|',
    ]
    for name, fmt in dictionary['formats'].items():
        lines.append(f'| `{name}` | {_cell(fmt["example"])} | {_cell(fmt["description"])} |')

    lines += ['', '## Identifiers', '']
    for key, entry in dictionary['identifiers'].items():
        lines += [f'### `{key}`', '', f'**{entry["name"]}.** {entry["definition"]}', '']
        if entry.get('notes'):
            lines += [entry['notes'], '']
        lines += ['Sources: ' + ', '.join(f'`{ref}`' for ref in entry['sources']), '']

    lines += ['## Stats', '']
    by_category: dict[str, list[tuple[str, dict]]] = {}
    for key, entry in dictionary['stats'].items():
        by_category.setdefault(entry['category'], []).append((key, entry))

    for category, entries in by_category.items():
        header = '| Column | Abbr | Name | Definition | Format | Sources |'
        lines += [f'### {category.replace("_", " ").capitalize()}', '', header, '|---|---|---|---|---|---|']
        for key, entry in entries:
            name = entry['name'] + (' (needs review)' if entry.get('needs_review') else '')
            if entry.get('url'):
                name = f'[{name}]({entry["url"]})'
            sources = ', '.join(f'`{ref}`' for ref in entry['sources']) or 'none'
            cells = [f'`{key}`', _cell(entry['abbr']), _cell(name), _cell(entry['definition']),
                     f'`{entry["format"]}`', _cell(sources)]
            lines.append('| ' + ' | '.join(cells) + ' |')
        notes = [(key, entry['notes']) for key, entry in entries if entry.get('notes')]
        if notes:
            lines += ['', 'Notes:', '']
            lines += [f'- `{key}`: {note}' for key, note in notes]
        lines.append('')

    lines += [
        '## Column families not yet defined',
        '',
        'A mart that uses one of these columns needs a dictionary entry first.',
        '',
    ]
    for key, family in dictionary['families'].items():
        lines.append(f'- **{key}** (`{family["pattern"]}`): {family["description"]}')

    lines += ['', '## Game-level and pitch-level sources', '']
    for key, source in dictionary['game_level_sources'].items():
        lines.append(f'- **{key}** (`{source["table"]}`): {source["description"]}')
    lines.append('')
    return '\n'.join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='validate only')
    args = parser.parse_args()

    dictionary = load()
    problems = validate(dictionary)
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        return 1
    if not args.check:
        MARKDOWN_PATH.write_text(render_markdown(dictionary))
        print(f'wrote {MARKDOWN_PATH}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
