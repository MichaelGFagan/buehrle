import pytest

from loaders.retrosheet.retrosheet_sync import find_file


@pytest.mark.parametrize(
    ('actual_name', 'requested_name'),
    [
        ('UMPIRES2025.TXT', 'UMPIRES2025.txt'),
        ('2026SCHEDULE.CSV', '2026schedule.csv'),
        ('gl2024.txt', 'GL2024.TXT'),
    ],
)
def test_find_file_ignores_filename_case(tmp_path, actual_name, requested_name):
    (tmp_path / actual_name).touch()

    assert find_file(str(tmp_path / requested_name)) == str(tmp_path / actual_name)


def test_find_file_returns_none_when_missing(tmp_path):
    assert find_file(str(tmp_path / 'UMPIRES2025.txt')) is None
    assert find_file(str(tmp_path / 'no_such_season' / 'UMPIRES2025.txt')) is None
