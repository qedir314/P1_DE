"""Static checks on the analytics SQL files: no database needed."""

import re
from pathlib import Path

import pytest

ANALYTICS_DIR = Path(__file__).resolve().parents[2] / "sql" / "analytics"
SQL_FILES = sorted(ANALYTICS_DIR.glob("*.sql"))
WRITE_KEYWORDS = ("INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "TRUNCATE")


def _without_comments(path: Path) -> str:
    """Return the file text without its comment lines, so only the SQL itself is checked."""
    lines = path.read_text(encoding="utf-8").splitlines()
    return "\n".join(line for line in lines if not line.lstrip().startswith("--"))


def test_at_least_eight_query_files():
    assert len(SQL_FILES) >= 8


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda path: path.name)
def test_every_file_starts_with_question_comment(path):
    first_line = path.read_text(encoding="utf-8").splitlines()[0]
    assert first_line.startswith("-- Question:")
    assert first_line.removeprefix("-- Question:").strip()


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda path: path.name)
def test_every_file_uses_cte_or_window_function(path):
    text = _without_comments(path)
    assert re.search(r"\bWITH\b|OVER \(", text, flags=re.IGNORECASE)


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda path: path.name)
def test_every_file_is_one_read_only_statement(path):
    text = _without_comments(path)
    assert text.count(";") == 1
    assert text.rstrip().endswith(";")
    for keyword in WRITE_KEYWORDS:
        assert not re.search(rf"\b{keyword}\b", text, flags=re.IGNORECASE), keyword
    for schema in ("silver.", "bronze.", "ops."):
        assert schema not in text, schema


def test_at_least_two_files_use_scd2_history():
    texts = [_without_comments(path) for path in SQL_FILES]
    history_files = [text for text in texts if "valid_from" in text]
    assert len(history_files) >= 2
    assert any("valid_to" in text for text in history_files)
