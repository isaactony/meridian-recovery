"""Static checks on the recovery SQL. The statements themselves only run in a Fabric Warehouse."""
import re
from pathlib import Path

import pytest

FILES = sorted((Path(__file__).resolve().parent.parent / "sql").glob("*.sql"))


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.stem)
def test_every_statement_has_a_name_and_ends_with_a_semicolon(path):
    parts = re.split(r"^-- name: (\w+)\n", path.read_text(), flags=re.M)
    names, statements = parts[1::2], parts[2::2]
    assert names and len(names) == len(set(names))
    # a comment after the last statement would swallow the time travel hint that Python adds at the end
    for name, sql in zip(names, statements):
        assert sql.strip().endswith(";"), name


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.stem)
def test_only_known_placeholders(path):
    assert set(re.findall(r"{(\w+)}", path.read_text())) <= {"before", "table", "tables", "bad_day"}
