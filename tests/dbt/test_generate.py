import importlib.util
from pathlib import Path

import pytest

GENERATE_PATH = Path(__file__).parents[2] / 'buehrle_dbt' / 'generate.py'


@pytest.fixture(scope='module')
def generate():
    spec = importlib.util.spec_from_file_location('dbt_generate', GENERATE_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_generated_files_are_up_to_date(generate):
    files = generate.expected_files(generate.load_dictionary())
    stale = [str(path) for path, text in files.items() if not path.exists() or path.read_text() != text]
    assert stale == [], 'run: uv run python buehrle_dbt/generate.py'


def test_every_model_column_is_in_the_dictionary(generate):
    entries = generate.dictionary_entries(generate.load_dictionary())
    for path in generate.MODELS.rglob('*.sql'):
        missing = [c for c in generate.model_columns(path.read_text()) if c not in entries]
        assert missing == [], f'{path.name}: {missing}'


def test_model_columns_reads_the_final_select(generate):
    sql = (
        'with a as (\n    select * from x\n)\n\n'
        'select\n    one,\n    cast(two as bigint) as second,\n    t.three\nfrom a\n'
    )
    assert generate.model_columns(sql) == ['one', 'second', 'three']


def test_new_mart_column_needs_a_dictionary_entry(generate):
    with pytest.raises(SystemExit, match='not_in_dictionary'):
        entries = generate.dictionary_entries(generate.load_dictionary())
        generate.render_schema({'players': ['not_in_dictionary']}, entries)


def test_percentages_reported_as_points_are_scaled_to_fractions(generate):
    entry = {'format': 'pct1', 'points_in': ['fangraphs.batting.hard_hit_pct']}
    expression = generate.staging_expression('hard_hit_pct', entry, 'hard_hit_pct', 'batting')
    assert expression == 'cast("hard_hit_pct" as double) / 100'


def test_fractions_are_not_scaled(generate):
    entry = {'format': 'pct1'}
    assert generate.staging_expression('bb_pct', entry, 'bb_pct', 'batting') == 'cast("bb_pct" as double)'
