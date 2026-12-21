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

import datetime as dt
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from metadata.ingestion.batches import NativeBatchInsert, insert_raw_batch
from metadata.rendering.dialects import postgres as pg


def batch(names=("id", "value"), types=("INTEGER", "STRING"), table="orders"):
  return NativeBatchInsert("raw", table, names, types, "parameterized INSERT")


def engine():
  return pg.PostgresExecutionEngine(SimpleNamespace(
    short_name="pgtest", security={"connection_string": "test-only"}))


def test_copy_csv_null_empty_literal_markers_and_escaping():
  values = [None, "", r"\N", r"\.", 'a,b"c', "a\r\nb\t\\", "München 東京 😀"]
  contract = batch(("value",), ("STRING",))
  with pg._copy_csv_buffer(contract, [(v,) for v in values]) as buf:
    assert buf.read() == '\\N\n""\n"\\N"\n"\\."\n"a,b""c"\n"a\r\nb\t\\"\n"München 東京 😀"\n'


@pytest.mark.parametrize("kind,value,expected", [
  ("INTEGER", -2147483648, '"-2147483648"'),
  ("BIGINT", 9223372036854775807, '"9223372036854775807"'),
  ("DECIMAL", Decimal("9999999999999999999999999999.1234567890"), '"9999999999999999999999999999.1234567890"'),
  ("FLOAT", float("nan"), '"NaN"'),
  ("FLOAT", float("inf"), '"Infinity"'),
  ("FLOAT", float("-inf"), '"-Infinity"'),
  ("FLOAT", -0.0, '"-0.0"'),
  ("BOOLEAN", False, '"false"'),
  ("DATE", dt.date(2024, 2, 29), '"2024-02-29"'),
  ("TIME", dt.time(12, 34, 56, 123456), '"12:34:56.123456"'),
  ("TIMESTAMP", dt.datetime(2025, 1, 1, 12, 34, 56, 123456), '"2025-01-01 12:34:56.123456"'),
  ("TIMESTAMP", dt.datetime(2025, 1, 1, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30))), '"2025-01-01 00:00:00+05:30"'),
  ("BINARY", b"\x00\xff\\", '"\\x00ff5c"'),
  ("BINARY", memoryview(b""), '"\\x"'),
  ("UUID", str(UUID(int=1)), '"00000000-0000-0000-0000-000000000001"'),
  ("JSON", '{"x":null}', '"{""x"":null}"'),
])
def test_copy_csv_canonical_values(kind, value, expected):
  assert pg._copy_csv_field(kind, value) == expected


@pytest.mark.parametrize("kind,value", [
  ("STRING", 42), ("STRING", "a\x00b"), ("INTEGER", True),
  ("DECIMAL", Decimal("Infinity")), ("DECIMAL", Decimal("NaN")),
  ("JSON", {"x": 1}), ("UUID", UUID(int=1)),
  ("TIME", dt.time(12, tzinfo=dt.timezone.utc)),
  ("BINARY", memoryview(b"1234")[::2]), (None, None),
])
def test_unqualified_batch_falls_back_before_opening_connection(monkeypatch, kind, value):
  e = engine()
  fallback = MagicMock(return_value=1)
  monkeypatch.setattr(e, "execute_many", fallback)
  driver = MagicMock()
  monkeypatch.setattr(pg, "psycopg2", driver)
  contract = batch(("v",), (kind,))
  rows = [(value,)]
  assert insert_raw_batch(e, contract, rows) == 1
  fallback.assert_called_once_with(contract.parameterized_sql, rows)
  driver.connect.assert_not_called()


def test_empty_and_malformed_batches_do_not_write(monkeypatch):
  e = engine()
  driver = MagicMock()
  monkeypatch.setattr(pg, "psycopg2", driver)
  fallback = MagicMock()
  monkeypatch.setattr(e, "execute_many", fallback)
  assert e.insert_batch(batch(), []) == 0
  with pytest.raises(ValueError, match="Row width"):
    e.insert_batch(batch(), [(1, "ok"), (2,)])
  driver.connect.assert_not_called()
  fallback.assert_not_called()


@pytest.fixture
def writer(monkeypatch):
  pytest.importorskip("psycopg2")
  e = engine()
  driver = MagicMock()
  conn = driver.connect.return_value
  cur = conn.cursor.return_value.__enter__.return_value
  cur.rowcount = 2
  cur.fetchone.return_value = (True,)
  statements = []
  payloads = []
  buffers = []
  def as_string(statement, context):
    statements.append(statement)
    assert context is cur
    return "COPY test" if "COPY " in repr(statement) else "raw.target"
  def copy(statement, buffer, *, size):
    assert statement == "COPY test"
    assert size == 65536
    payloads.append(buffer.read())
    buffers.append(buffer)
  monkeypatch.setattr(pg.pg_sql.Composed, "as_string", as_string)
  cur.copy_expert.side_effect = copy
  monkeypatch.setattr(pg, "psycopg2", driver)
  fallback = MagicMock()
  monkeypatch.setattr(e, "execute_many", fallback)
  return e, driver, conn, cur, statements, payloads, buffers, fallback


def test_copy_dispatch_preserves_identifier_semantics_and_closes(writer):
  e, driver, conn, cur, statements, payloads, buffers, fallback = writer
  contract = batch(("MixedCase", 'Text "Value"'), ("INTEGER", "STRING"), 'Order "Rows"')
  assert insert_raw_batch(e, contract, [(1, None), (2, "")]) == 2
  sql = pg.pg_sql
  expected = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV, NULL {})").format(
    sql.SQL(".").join([sql.SQL("raw"), sql.Identifier('Order "Rows"')]),
    sql.SQL(", ").join([sql.SQL("MixedCase"), sql.Identifier('Text "Value"')]),
    sql.Literal(r"\N"))
  assert statements[-1] == expected
  assert len(statements) == 2
  assert cur.execute.call_args.args[1] == ("raw.target",)
  assert payloads == ['"1",\\N\n"2",""\n']
  assert buffers[0].closed
  driver.connect.assert_called_once_with("test-only")
  conn.commit.assert_called_once_with()
  conn.close.assert_called_once_with()
  conn.rollback.assert_not_called()
  fallback.assert_not_called()


@pytest.mark.parametrize("stage", ["copy", "commit"])
def test_copy_failure_rolls_back_closes_and_never_retries(writer, stage):
  e, driver, conn, cur, statements, payloads, buffers, fallback = writer
  error = RuntimeError("write failed")
  if stage == "copy":
    cur.copy_expert.side_effect = error
  else:
    conn.commit.side_effect = error
  with pytest.raises(RuntimeError, match="write failed"):
    insert_raw_batch(e, batch(), [(1, "ok")])
  conn.rollback.assert_called_once_with()
  conn.close.assert_called_once_with()
  driver.connect.assert_called_once_with("test-only")
  fallback.assert_not_called()
  if stage == "copy":
    conn.commit.assert_not_called()
  else:
    assert buffers[0].closed


@pytest.mark.parametrize("qualification", [(False,), None])
def test_non_plain_target_uses_parameter_path_before_dml(writer, qualification):
  e, driver, conn, cur, statements, payloads, buffers, fallback = writer
  cur.fetchone.return_value = qualification
  contract = batch()
  rows = [(1, "one"), (2, "two")]
  assert insert_raw_batch(e, contract, rows) == 2
  cur.copy_expert.assert_not_called()
  cur.executemany.assert_called_once_with(contract.parameterized_sql, rows)
  conn.commit.assert_called_once_with()
  conn.close.assert_called_once_with()
  fallback.assert_not_called()
