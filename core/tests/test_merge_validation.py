"""
elevata - Metadata-driven Data Platform Framework
Copyright © 2025-2026 Ilona Tag

This file is part of elevata.

elevata is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of
the License, or (at your option) any later version.

elevata is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with elevata. If not, see <https://www.gnu.org/licenses/>.

Contact: <https://github.com/elevata-labs/elevata>.
"""

import sqlite3

import pytest
from django.core.exceptions import ValidationError

from metadata.rendering.dialects.duckdb import DuckDBDialect
from metadata.services.merge_validation import validate_merge_data


@pytest.mark.parametrize("source,target,match,bks,immutable,expected", [
  ([(1, "A", "X")], [(1, "A", "X")], ("sk",), ("bk",), ("sk", "bk"), None),
  ([(None, "A", "X")], [], ("sk",), (), ("sk",), "source contains NULL"),
  ([(1, "A", "X"), (1, "B", "Y")], [], ("sk",), (), ("sk",), "source contains NULL or duplicate"),
  ([], [(1, "A", "X"), (1, "B", "Y")], ("sk",), (), ("sk",), "target contains NULL or duplicate"),
  ([(1, "A", "X")], [(2, "A", "X")], ("sk",), ("bk",), ("sk", "bk"), "identity changed"),
  ([(1, "A", "X")], [(1, "B", "X")], ("sk",), ("bk",), ("sk", "bk"), "identity changed"),
  ([(1, "A", "X"), (2, "A", "Y")], [], ("sk",), (), ("sk", "bk"), None),
  ([(1, "A", "X"), (2, "A", "Y")], [], ("sk",), ("bk",), ("sk", "bk"), "source contains NULL or duplicate"),
  ([(1, "A", "X"), (2, "A", "Y")], [], ("bk", "part"), ("bk", "part"), ("bk", "part"), None),
  ([(1, "A", "X"), (2, "A", "X")], [], ("bk", "part"), ("bk", "part"), ("bk", "part"), "source contains NULL or duplicate"),
  ([(1, None, "X")], [(1, "A", "X")], ("sk",), (), ("sk", "bk"), "identity changed"),
  ([], [], ("sk",), (), ("sk",), None),
])
def test_validate_merge_data(source, target, match, bks, immutable, expected):
  # Exercise the shared ANSI SQL against real relational data, not mocked counts.
  conn = sqlite3.connect(":memory:")
  try:
    for name, rows in (("src", source), ("dst", target)):
      conn.execute(f"CREATE TABLE {name} (sk INTEGER, bk TEXT, part TEXT)")
      conn.executemany(f"INSERT INTO {name} VALUES (?, ?, ?)", rows)
    def validate():
      validate_merge_data(
        match_keys=match, immutable_columns=immutable,
        alternate_identity_keys=(bks,) if bks else (), dialect=DuckDBDialect(),
        execute_scalar=lambda sql: conn.execute(sql).fetchone()[0],
        source_sql="src", target_sql="dst",
      )
    if expected:
      with pytest.raises(ValidationError, match=expected):
        validate()
    else:
      validate()
    assert conn.execute("SELECT * FROM dst").fetchall() == target
  finally:
    conn.close()


def test_missing_validation_result_fails_closed():
  with pytest.raises(ValidationError, match="did not return a clear result"):
    validate_merge_data(
      match_keys=("sk",), immutable_columns=("sk",),
      dialect=DuckDBDialect(), execute_scalar=lambda sql: None,
      source_sql="src", target_sql="dst",
    )


@pytest.mark.parametrize("scope,source,target,alternate,expected", [
  ("matched", [(1, "A")], [(2, "B"), (2, "B")], (), None),
  ("full", [(1, "A")], [(2, "B"), (2, "B")], (), "target contains"),
  ("matched", [(1, "A")], [(1, "A"), (1, "A")], (), "target contains"),
  ("matched", [(1, "A")], [(2, "A"), (3, "A")], (("bk",),), "target contains"),
  ("matched", [(1, "A")], [(2, "A")], (("bk",),), "identity changed"),
  ("matched", [(None, "A")], [], (), "source contains"),
  ("matched", [], [(2, "B"), (2, "B")], (), None),
  ("matched", [(1, "A")], [(None, "B")], (), None),
])
def test_merge_target_scope(scope, source, target, alternate, expected):
  with sqlite3.connect(":memory:") as conn:
    for name, rows in (("src", source), ("dst", target)):
      conn.execute(f"CREATE TABLE {name} (sk INTEGER, bk TEXT)")
      conn.executemany(f"INSERT INTO {name} VALUES (?, ?)", rows)
    def validate():
      validate_merge_data(
        dialect=DuckDBDialect(), execute_scalar=lambda sql: conn.execute(sql).fetchone()[0],
        source_sql="src", target_sql="dst", match_keys=("sk",),
        immutable_columns=("sk", "bk") if alternate else ("sk",),
        alternate_identity_keys=alternate, target_scope=scope,
      )
    if expected:
      with pytest.raises(ValidationError, match=expected):
        validate()
    else:
      validate()
    assert conn.execute("SELECT * FROM dst").fetchall() == target


@pytest.mark.parametrize("keys,immutable,scope", [
  ((), (), "full"),
  (("sk", "sk"), ("sk",), "full"),
  (("sk",), ("bk",), "full"),
  (("sk",), ("sk",), "unknown"),
])
def test_invalid_merge_validation_contract(keys, immutable, scope):
  with pytest.raises(ValueError):
    validate_merge_data(
      dialect=DuckDBDialect(), execute_scalar=lambda sql: pytest.fail("Unexpected SQL"),
      source_sql="src", target_sql="dst", match_keys=keys,
      immutable_columns=immutable, target_scope=scope,
    )


@pytest.mark.parametrize("source,target,expected", [
  ([(1, "A")], [(2, "A")], None),
  ([(1, "A")], [(1, "B")], None),
  ([(1, "A"), (1, "B")], [], "source contains"),
  ([(1, "A"), (2, "A")], [], "source contains"),
  ([], [(1, "A"), (2, "A")], "target contains"),
  ([(None, "A")], [], "source contains"),
  ([], [(1, None)], "target contains"),
])
def test_operation_safety_without_cross_load_consistency(source, target, expected):
  with sqlite3.connect(":memory:") as conn:
    for name, rows in (("src", source), ("dst", target)):
      conn.execute(f"CREATE TABLE {name} (sk INTEGER, bk TEXT)")
      conn.executemany(f"INSERT INTO {name} VALUES (?, ?)", rows)
    def validate():
      validate_merge_data(
        dialect=DuckDBDialect(), execute_scalar=lambda sql: conn.execute(sql).fetchone()[0],
        source_sql="src", target_sql="dst", match_keys=("sk",),
        immutable_columns=("sk", "bk"), alternate_identity_keys=(("bk",),),
        validate_identity_consistency=False,
      )
    if expected:
      with pytest.raises(ValidationError, match=expected):
        validate()
    else:
      validate()


@pytest.mark.parametrize("source,target,expected", [
  ([(1, "A", "X")], [(1, "A", "X")], None),
  ([(1, "A", "X")], [(2, "A", "X")], "identity changed"),
  ([(1, "A", "X")], [(1, "A", "Y")], "identity changed"),
  ([(1, "A", "X")], [(2, "A", "Y")], None),
])
def test_full_consistency_with_composite_alternate_key(source, target, expected):
  with sqlite3.connect(":memory:") as conn:
    for name, rows in (("src", source), ("dst", target)):
      conn.execute(f"CREATE TABLE {name} (sk INTEGER, bk TEXT, part TEXT)")
      conn.executemany(f"INSERT INTO {name} VALUES (?, ?, ?)", rows)
    def validate():
      validate_merge_data(
        dialect=DuckDBDialect(), execute_scalar=lambda sql: conn.execute(sql).fetchone()[0],
        source_sql="src", target_sql="dst", match_keys=("sk",),
        immutable_columns=("sk", "bk", "part"), alternate_identity_keys=(("bk", "part"),),
      )
    if expected:
      with pytest.raises(ValidationError, match=expected):
        validate()
    else:
      validate()
