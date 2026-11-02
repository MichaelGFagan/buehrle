import importlib.util
from pathlib import Path

import pytest

BUILD_PATH = Path(__file__).parents[2] / 'docs' / 'data_dictionary' / 'build.py'


@pytest.fixture(scope='module')
def build():
    spec = importlib.util.spec_from_file_location('data_dictionary_build', BUILD_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_dictionary_is_valid(build):
    assert build.validate(build.load()) == []


def test_markdown_is_up_to_date(build):
    assert build.MARKDOWN_PATH.read_text() == build.render_markdown(build.load())


def test_validate_catches_problems(build):
    dictionary = {
        'formats': {'int': {}},
        'identifiers': {},
        'families': {},
        'stats': {
            'Bad-Name': {'abbr': 'X', 'name': 'X', 'definition': 'x', 'format': 'nope', 'category': 'counting',
                         'sources': ['not_a_ref']},
        },
    }
    problems = '\n'.join(build.validate(dictionary))
    assert 'snake_case' in problems
    assert 'unknown format' in problems
    assert 'not_a_ref' in problems
    assert 'missing url' in problems


def test_validate_catches_column_mapped_twice(build):
    entry = {'abbr': 'X', 'name': 'X', 'definition': 'x', 'format': 'int', 'category': 'counting',
             'url': 'https://example.com', 'sources': ['a.b.c']}
    stats = {'one': entry, 'two': dict(entry)}
    dictionary = {'formats': {'int': {}}, 'identifiers': {}, 'families': {}, 'stats': stats}
    assert any('mapped to both' in problem for problem in build.validate(dictionary))
