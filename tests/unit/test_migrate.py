from pathlib import Path

import pytest

from quake_pipeline.db.migrate import (
    MigrationError,
    _checksum,
    _list_migration_files,
    _read_migration,
)


def create_files(directory: Path, *names: str) -> None:
    for name in names:
        (directory / name).write_bytes(b"SELECT 1;\n")


def test_checksum_is_sha256_hex():
    checksum = _checksum(b"SELECT 1;")

    assert len(checksum) == 64
    assert set(checksum) <= set("0123456789abcdef")
    assert checksum == _checksum(b"SELECT 1;")
    assert checksum != _checksum(b"SELECT 2;")


def test_checksum_ignores_crlf():
    assert _checksum(b"a\r\nb\r\n") == _checksum(b"a\nb\n")


def test_list_files_sorted_and_sql_only(tmp_path):
    create_files(tmp_path, "010_c.sql", "002_b.sql", "001_a.sql", "README.md")

    names = [path.name for path in _list_migration_files(tmp_path)]

    assert names == ["001_a.sql", "002_b.sql", "010_c.sql"]


@pytest.mark.parametrize("name", ["1_x.sql", "003-bronze.sql", "004_Upper.sql", "005_.sql"])
def test_list_files_rejects_bad_name(tmp_path, name):
    create_files(tmp_path, name)

    with pytest.raises(MigrationError, match=name):
        _list_migration_files(tmp_path)


def test_list_files_rejects_duplicate_number(tmp_path):
    create_files(tmp_path, "002_a.sql", "002_b.sql")

    with pytest.raises(MigrationError, match="002_a.sql and 002_b.sql"):
        _list_migration_files(tmp_path)


def test_list_files_missing_directory(tmp_path):
    with pytest.raises(MigrationError, match="no_such_folder"):
        _list_migration_files(tmp_path / "no_such_folder")


def test_read_migration_accepts_byte_order_mark(tmp_path):
    path = tmp_path / "001_a.sql"
    path.write_bytes(b"\xef\xbb\xbfSELECT 1;\n")

    assert _read_migration(path).sql == "SELECT 1;\n"


@pytest.mark.parametrize("data", [b"", b" \r\n\t", b"SELECT 1; -- \xff\n"])
def test_read_migration_rejects_empty_or_non_utf8_file(tmp_path, data):
    path = tmp_path / "001_a.sql"
    path.write_bytes(data)

    with pytest.raises(MigrationError, match="001_a.sql"):
        _read_migration(path)
