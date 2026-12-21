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
from contextlib import nullcontext
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import pytest

from metadata.ingestion.batches import insert_raw_batch
from metadata.ingestion.landing import prepare_raw_batch_insert, land_raw_json_records
from metadata.ingestion import native_raw
from metadata.rendering.dialects.base import BaseExecutionEngine
from metadata.rendering.dialects.duckdb import DuckDBDialect, DuckDbExecutionEngine


class ParameterEngine(BaseExecutionEngine):
  def __init__(self):
    self.calls = []

  def execute_many(self, sql, rows):
    self.calls.append((sql, rows))
    return None


class LegacyEngine:
  def __init__(self):
    self.calls = []

  def execute_many(self, sql, rows):
    self.calls.append((sql, rows))
    return None


def make_batch(table, names, types):
  td = SimpleNamespace(target_schema=SimpleNamespace(schema_name="raw"), target_dataset_name=table)
  columns = [SimpleNamespace(target_column_name=n, datatype=t) for n, t in zip(names, types)]
  return prepare_raw_batch_insert(dialect=DuckDBDialect(), td=td, target_columns=columns, insert_cols=list(names))


@pytest.mark.parametrize("engine_type", [ParameterEngine, LegacyEngine])
def test_legacy_batch_dispatch_preserves_parameter_sql(engine_type):
  engine = engine_type()
  batch = make_batch("orders", ["id", "value"], ["INTEGER", "STRING"])
  rows = [(1, "one"), (2, None)]
  insert_raw_batch(engine, batch, rows)
  assert engine.calls == [(batch.parameterized_sql, rows)]
  assert insert_raw_batch(engine, batch, []) == 0
  assert len(engine.calls) == 1


def test_batch_contract_uses_insert_order_not_model_order():
  td = SimpleNamespace(target_schema=SimpleNamespace(schema_name="raw"), target_dataset_name="test")
  cols = [SimpleNamespace(target_column_name="loaded_at", datatype="TIMESTAMP"),
          SimpleNamespace(target_column_name="id", datatype="INTEGER")]
  batch = prepare_raw_batch_insert(dialect=DuckDBDialect(), td=td, target_columns=cols, insert_cols=["id", "loaded_at"])
  assert batch.column_names == ("id", "loaded_at")
  assert batch.column_types == ("INTEGER", "TIMESTAMP")


@pytest.fixture
def duck_engine(tmp_path):
  pytest.importorskip("duckdb")
  pytest.importorskip("pyarrow")
  engine = DuckDbExecutionEngine(SimpleNamespace(short_name="test", security=str(tmp_path / "test.duckdb")))
  try:
    engine.execute('CREATE SCHEMA raw')
    yield engine
  finally:
    engine.close()


@pytest.mark.parametrize("timezone", ["UTC", "Europe/Berlin"])
def test_duckdb_arrow_persisted_type_and_value_parity(duck_engine, monkeypatch, timezone):
  engine = duck_engine
  names = ("id", "big", "exact", "ratio", "flag", 'quoted " name', "day", "clock", "ts", "aware", "bytes", "guid", "document", "payload", "loaded_at")
  kinds = ("INTEGER", "BIGINT", "DECIMAL", "FLOAT", "BOOLEAN", "STRING", "DATE", "TIME", "TIMESTAMP", "TIMESTAMP", "BINARY", "UUID", "JSON", "STRING", "TIMESTAMP")
  physical = ("INTEGER", "BIGINT", "DECIMAL(38,10)", "DOUBLE", "BOOLEAN", "VARCHAR", "DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ", "BLOB", "UUID", "JSON", "VARCHAR", "TIMESTAMP")
  dialect = DuckDBDialect()
  fields = ", ".join(f"{dialect.quote_ident(n)} {t}" for n, t in zip(names, physical))
  for table in ("reference", 'Arrow " table'):
    engine.execute(f"CREATE TABLE raw.{dialect.quote_ident(table)} ({fields})")
  engine.execute(f"SET TimeZone = '{timezone}'")
  moment = dt.datetime(2025, 1, 1, 12, 0, 0, 123456)
  rows = [(0,) + (None,) * (len(names) - 1),
          (1, 2**63 - 1, Decimal("9999999999999999999999999999.1234567890"), -1.25, True, "München – 東京", moment.date(), moment.time(), moment, moment.replace(tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30))), b"\x00\xff", UUID(int=1), '{"x":1}', None, moment.replace(tzinfo=dt.timezone.utc)),
          (2, -(2**63), Decimal("-0.12345"), 0.0, False, "", moment.date(), moment.time(), moment, moment.replace(tzinfo=dt.timezone.utc), b"", UUID(int=2), "null", None, moment.replace(tzinfo=dt.timezone.utc))]
  ref = make_batch("reference", names, kinds)
  batch = make_batch('Arrow " table', names, kinds)
  engine.execute_many(ref.parameterized_sql, rows)
  # Ensure the optimized path really ran, rather than a silent parameter fallback.
  con = engine._get_conn()
  import metadata.rendering.dialects.duckdb as module
  original = module._arrow_table
  tables = []
  def capture(pa, batch, rows):
    table = original(pa, batch, rows)
    assert table is not None
    tables.append(table.num_rows)
    return table
  monkeypatch.setattr(module, "_arrow_table", capture)
  assert insert_raw_batch(engine, batch, rows[:1]) == 1
  assert insert_raw_batch(engine, batch, rows[1:]) == 2
  assert tables == [1, 2]
  engine.execute("CHECKPOINT")
  engine.close()
  assert engine.fetch_all('SELECT * FROM raw."Arrow "" table" ORDER BY id') == engine.fetch_all('SELECT * FROM raw.reference ORDER BY id')
  assert engine.fetch_all('DESCRIBE raw."Arrow "" table"') == engine.fetch_all('DESCRIBE raw.reference')


def test_duckdb_arrow_failure_rolls_back_without_retry(duck_engine):
  import duckdb
  engine = duck_engine
  engine.execute('CREATE TABLE raw.orders (id INTEGER PRIMARY KEY, label VARCHAR)')
  batch = make_batch("orders", ["id", "label"], ["INTEGER", "STRING"])
  assert insert_raw_batch(engine, batch, [(1, "first")]) == 1
  with pytest.raises(duckdb.ConstraintException):
    insert_raw_batch(engine, batch, [(2, "second"), (1, "duplicate")])
  assert engine.fetch_all('SELECT id FROM raw.orders ORDER BY id') == [(1,)]
  assert insert_raw_batch(engine, batch, [(2, "second")]) == 1
  assert engine.fetch_all('SELECT id FROM raw.orders ORDER BY id') == [(1,), (2,)]
  with pytest.raises(ValueError, match="Row width"):
    insert_raw_batch(engine, batch, [(3,)])
  assert engine.fetch_all('SELECT id FROM raw.orders ORDER BY id') == [(1,), (2,)]


def test_duckdb_unqualified_values_keep_native_parameter_casts(duck_engine, monkeypatch):
  engine = duck_engine
  engine.execute('CREATE TABLE raw.orders (id INTEGER PRIMARY KEY, label VARCHAR)')
  batch = make_batch("orders", ["id", "label"], ["INTEGER", "STRING"])
  # The source supplies a non-string representation. Do not invent a Python cast.
  import metadata.rendering.dialects.duckdb as module
  original = module._arrow_table
  seen = []
  def capture(pa, batch, rows):
    result = original(pa, batch, rows)
    seen.append(result is None)
    return result
  monkeypatch.setattr(module, "_arrow_table", capture)
  assert insert_raw_batch(engine, batch, [(1, 42)]) == 1
  assert seen == [True]
  assert engine.fetch_all('SELECT * FROM raw.orders') == [(1, "42")]
  import duckdb
  with pytest.raises(duckdb.ConstraintException):
    insert_raw_batch(engine, batch, [(2, 43), (1, 44)])
  assert engine.fetch_all('SELECT * FROM raw.orders') == [(1, "42")]


def test_duckdb_conversion_error_does_not_retry_or_write(duck_engine, monkeypatch):
  import pyarrow as pa
  import metadata.rendering.dialects.duckdb as module
  engine = duck_engine
  engine.execute('CREATE TABLE raw.orders (id INTEGER PRIMARY KEY)')
  batch = make_batch("orders", ["id"], ["INTEGER"])
  insert_raw_batch(engine, batch, [(1,)])
  def fail(*args):
    raise pa.ArrowInvalid("conversion failed")
  with monkeypatch.context() as patch:
    patch.setattr(module, "_arrow_table", fail)
    with pytest.raises(pa.ArrowInvalid, match="conversion failed"):
      insert_raw_batch(engine, batch, [(2,)])
  assert engine.fetch_all('SELECT id FROM raw.orders') == [(1,)]
  assert insert_raw_batch(engine, batch, [(2,)]) == 1


class RelatedRows(list):
  def filter(self, **kwargs):
    return RelatedRows(c for c in self if all(getattr(c, k, None) == v for k, v in kwargs.items()))

  def order_by(self, key):
    return RelatedRows(sorted(self, key=lambda row: getattr(row, key)))

  def all(self):
    return self


class RecordingEngine(BaseExecutionEngine):
  def __init__(self):
    self.batches = []

  def execute(self, sql):
    pass

  def execute_many(self, sql, rows):
    raise AssertionError("Expected structured batch path")

  def insert_batch(self, batch, rows):
    self.batches.append((batch, list(rows)))
    return len(rows)


def raw_inputs():
  source = SimpleNamespace(
    source_columns=RelatedRows([SimpleNamespace(source_column_name="id", integrate=True, ordinal_position=1, json_path="$.id")]),
    source_system=SimpleNamespace(type="mssql", short_name="src"),
    schema_name="dbo", source_dataset_name="orders", incremental=False,
    portable_increment_filter=None,
  )
  cols = [("id", "INTEGER", ""), ("loaded_at", "TIMESTAMP", "loaded_at"),
          ("payload", "STRING", "payload"), ("load_run_id", "STRING", "load_run_id")]
  target = SimpleNamespace(id=1, target_dataset_name="orders", target_schema=SimpleNamespace(schema_name="raw", short_name="raw"),
    target_columns=RelatedRows(SimpleNamespace(target_column_name=n, datatype=t, system_role=role, ordinal_position=i, active=True)
                               for i, (n, t, role) in enumerate(cols)))
  return source, target


def test_relational_ingestion_dispatches_ordered_bounded_batches(monkeypatch):
  source, target = raw_inputs()
  engine = RecordingEngine()
  dialect = DuckDBDialect()
  fake_connection = SimpleNamespace(execute=lambda sql: [(1,), (2,), (3,)])
  fake_source = SimpleNamespace(dialect=SimpleNamespace(name="mssql"), connect=lambda: nullcontext(fake_connection))
  monkeypatch.setattr(native_raw, "engine_for_source_system", lambda **kw: fake_source)
  monkeypatch.setattr(native_raw, "get_active_dialect", lambda name: dialect)
  monkeypatch.setattr(native_raw, "build_source_dataset_select_sql", lambda *a, **kw: "SELECT id FROM orders")
  monkeypatch.setattr(native_raw, "ensure_load_run_log_table_once", lambda **kw: None)
  monkeypatch.setattr(native_raw, "ensure_target_schema_once", lambda **kw: None)
  monkeypatch.setattr(native_raw, "build_load_run_log_row", lambda **kw: {})
  monkeypatch.setattr(dialect, "render_create_table_if_not_exists", lambda td: "CREATE TABLE orders (id INT)")
  monkeypatch.setattr(dialect, "render_insert_load_run_log", lambda **kw: None)
  result = native_raw.ingest_raw_relational(source_dataset=source, td=target, target_system=SimpleNamespace(short_name="dwh"),
      dialect=dialect, profile=SimpleNamespace(name="dev"), batch_run_id="batch", load_run_id="run", chunk_size=2, target_engine=engine)
  assert result["rows_affected"] == 3
  assert [len(rows) for _, rows in engine.batches] == [2, 1]
  for batch, rows in engine.batches:
    assert batch.column_names == ("id", "payload", "load_run_id", "loaded_at")
    assert batch.column_types == ("INTEGER", "STRING", "STRING", "TIMESTAMP")
    assert all(row[1] is None and row[2] == "run" and isinstance(row[3], dt.datetime) for row in rows)
  assert [row[0] for _, rows in engine.batches for row in rows] == [1, 2, 3]


def test_json_landing_dispatches_ordered_bounded_batches():
  source, target = raw_inputs()
  engine = RecordingEngine()
  land_raw_json_records(target_engine=engine, target_dialect=DuckDBDialect(), td=target,
      records=[{"id": 1}, {"id": 2}, {"id": 3}], batch_run_id="batch", load_run_id="run",
      target_system=SimpleNamespace(short_name="dwh"), profile=SimpleNamespace(name="dev"),
      source_dataset=source, chunk_size=2, rebuild=False, write_run_log=False)
  assert [len(rows) for _, rows in engine.batches] == [2, 1]
  for batch, rows in engine.batches:
    assert batch.column_names == ("id", "loaded_at", "payload", "load_run_id")
    assert batch.column_types == ("INTEGER", "TIMESTAMP", "STRING", "STRING")
    assert all(isinstance(row[1], dt.datetime) and row[3] == "run" for row in rows)
  assert [row[0] for _, rows in engine.batches for row in rows] == [1, 2, 3]
