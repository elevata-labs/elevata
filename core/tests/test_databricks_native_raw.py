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

from datetime import datetime, timezone
from decimal import Decimal
import json
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from metadata.ingestion.batches import NativeBatchInsert
from metadata.ingestion.connectors import (
  DbSecret, _build_databricks_url, _coerce_secret_to_url,
)
from metadata.rendering.dialects.databricks import DatabricksDialect, DatabricksExecutionEngine
from metadata.rendering.dialects import databricks_raw as raw


BATCH = NativeBatchInsert(
  schema_name="raw", table_name="orders",
  column_names=("id", "amount", "payload", "loaded_at", "blob"),
  column_types=("BIGINT", "DECIMAL", "STRING", "TIMESTAMP", "BINARY"),
  parameterized_sql="INSERT INTO raw.orders (id, amount, payload, loaded_at, blob) VALUES (?, ?, ?, ?, ?);",
)

FIELDS = [("id", "BIGINT"), ("amount", "DECIMAL(38,9)"), ("payload", "STRING"),
          ("loaded_at", "TIMESTAMP"), ("blob", "BINARY")]
ROW = (2**63 - 1, Decimal("99999999999999999999999999999.123456789"),
       "München O'Brien\\東京\n", datetime(2026, 12, 21, 2, 1, 0, 123456, tzinfo=timezone.utc),
       b"\x00\xff\x27\x5c")


class FakeEngine:
  catalog = "dbdwh"

  def __init__(self):
    self.statements = []
    self.bound = []

  def execute(self, sql):
    self.statements.append(sql)

  def fetch_all(self, sql):
    self.statements.append(sql)
    return [(*field, None) for field in FIELDS]

  def execute_bound(self, sql, params):
    self.bound.append((sql, params))


def test_json_uses_bound_values_and_preserves_exact_scalar_text():
  engine = FakeEngine()
  assert list(raw.insert_raw_batches(engine, BATCH, [[ROW]], allow_parquet=True)) == [1]
  assert not any(sql.startswith("CREATE VOLUME") for sql in engine.statements)
  sql, params = engine.bound[0]
  assert sql.count("?") == 1
  assert "O'Brien" not in sql
  assert "CAST(r.c1 AS DECIMAL(38,9))" in sql and "unhex(r.c4)" in sql
  record = json.loads(params[0])["rows"][0]
  assert record == {"c0": str(2**63-1), "c1": str(ROW[1]), "c2": ROW[2],
                    "c3": ROW[3].isoformat(timespec="microseconds"), "c4": "00ff275c"}
  assert "SET ANSI_MODE = true" in engine.statements


def test_json_chunks_are_bounded_and_keep_null_and_empty_bytes_distinct(monkeypatch):
  monkeypatch.setattr(raw, "JSON_BYTES", 400)
  rows = [ROW, (*ROW[:-1], b""), (*ROW[:-1], None)]
  batches = list(raw._json_payloads(BATCH, FIELDS, [rows]))
  assert sum(n for _, n in batches) == 3
  result = [record["c4"] for payload, _ in batches for record in json.loads(payload)["rows"]]
  assert result == ["00ff275c", "", None]
  assert all(len(payload.encode("utf-8")) <= 400 for payload, _ in batches)


def test_decimal_rounding_and_integer_overflow_fail_closed():
  with pytest.raises(ValueError, match="lose precision"):
    raw._normalize(Decimal("1.234"), "DECIMAL(12,2)", "DECIMAL")
  with pytest.raises(ValueError, match="Integer"):
    raw._normalize(2**31, "INT", "INTEGER")


def test_physical_contract_missing_column_blocks_write():
  engine = FakeEngine()
  engine.fetch_all = lambda _sql: [("id", "BIGINT", None)]
  with pytest.raises(ValueError, match="contract"):
    list(raw.insert_raw_batches(engine, BATCH, [[ROW]], allow_parquet=True))
  assert not engine.bound


def test_confirmed_volume_denial_selects_json_before_any_write(monkeypatch):
  pytest.importorskip("pyarrow")
  monkeypatch.setattr(raw, "PARQUET_MIN_ROWS", 2)
  engine = FakeEngine()
  original_execute = engine.execute

  def execute(sql):
    original_execute(sql)
    if sql.startswith("CREATE VOLUME"):
      raise RuntimeError("PERMISSION_DENIED: CREATE VOLUME")
  engine.execute = execute
  assert sum(raw.insert_raw_batches(engine, BATCH, [[ROW], [ROW]], allow_parquet=True)) == 2
  assert engine.bound
  assert not any(sql.startswith("DROP VOLUME") for sql in engine.statements)


def test_ambiguous_volume_creation_never_replays_or_drops(monkeypatch):
  pytest.importorskip("pyarrow")
  monkeypatch.setattr(raw, "PARQUET_MIN_ROWS", 1)
  engine = FakeEngine()
  original_execute = engine.execute

  def execute(sql):
    original_execute(sql)
    if sql.startswith("CREATE VOLUME"):
      raise TimeoutError("network timeout")
  engine.execute = execute
  with pytest.raises(TimeoutError):
    list(raw.insert_raw_batches(engine, BATCH, [[ROW]], allow_parquet=True))
  assert not engine.bound
  assert not any(sql.startswith("DROP VOLUME") for sql in engine.statements)


def test_parquet_copy_failure_has_no_json_fallback(monkeypatch):
  pytest.importorskip("pyarrow")
  monkeypatch.setattr(raw, "PARQUET_MIN_ROWS", 2)
  engine = FakeEngine()

  def failed_copy(*args, **kwargs):
    raise RuntimeError("ambiguous COPY")
    yield 0
  monkeypatch.setattr(raw, "_parquet_write", failed_copy)
  with pytest.raises(RuntimeError, match="ambiguous COPY"):
    list(raw.insert_raw_batches(engine, BATCH, [[ROW], [ROW]], allow_parquet=True))
  creates = [sql for sql in engine.statements if sql.startswith("CREATE VOLUME ")]
  drops = [sql for sql in engine.statements if sql.startswith("DROP VOLUME ")]
  assert len(creates) == len(drops) == 1
  assert creates[0].removeprefix("CREATE VOLUME ") == drops[0].removeprefix("DROP VOLUME ")
  assert not engine.bound


def test_arrow_exact_values_and_physical_types():
  pa = pytest.importorskip("pyarrow")
  schema = pa.schema([pa.field(name, raw._arrow_type(pa, typ)) for name, typ in FIELDS])
  table = raw._arrow_table(pa, BATCH, FIELDS, schema, [ROW])
  assert tuple(table.to_pylist()[0].values()) == ROW
  assert str(schema.field("amount").type) == "decimal128(38, 9)"
  assert str(schema.field("loaded_at").type) == "timestamp[us, tz=UTC]"


def test_new_native_marker_and_official_url_keep_existing_secret_usable():
  assert DatabricksDialect().param_placeholder() == "?"
  sec = DbSecret(dialect="databricks+connector", host="example.cloud.databricks.com",
                 database="dbdwh", password="a+b@c", schema="raw",
                 extra_kv={"http_path": "/sql/1.0/warehouses/example"})
  url = urlsplit(_build_databricks_url(sec))
  assert url.scheme == "databricks" and url.path == ""
  assert url.password == "a%2Bb%40c"
  assert parse_qs(url.query) == {"catalog": ["dbdwh"], "schema": ["raw"],
                                "http_path": ["/sql/1.0/warehouses/example"]}
  old = DbSecret(url="databricks+connector://token:abc@example.com:443/dbdwh?http_path=%2Fsql%2F1.0&schema=raw")
  migrated = urlsplit(_coerce_secret_to_url(old))
  assert migrated.scheme == "databricks" and not migrated.path
  assert parse_qs(migrated.query)["catalog"] == ["dbdwh"]
  assert _coerce_secret_to_url(DbSecret(url="postgresql://user:pw@host/db")) == "postgresql://user:pw@host/db"
  with pytest.raises(ValueError, match="Conflicting"):
    _coerce_secret_to_url(DbSecret(url="databricks://token:abc@example.com/one?catalog=two"))


def test_generic_native_binding_never_retries_after_failure(monkeypatch):
  system = SimpleNamespace(short_name="dbx", security={
    "server_hostname": "example.com", "http_path": "/sql/1.0/warehouses/example",
    "access_token": "token", "catalog": "dbdwh",
  })
  engine = DatabricksExecutionEngine(system)
  calls = []
  class Cursor:
    def execute(self, sql, params):
      calls.append((sql, params))
      raise RuntimeError("ambiguous native write")
  monkeypatch.setattr(engine, "_ensure_cursor", lambda: Cursor())
  with pytest.raises(RuntimeError, match="ambiguous"):
    engine.execute_many("INSERT INTO raw.orders VALUES (?)", [(1,), (2,)])
  assert calls == [("INSERT INTO raw.orders VALUES (?)", [1])]


def test_parquet_copy_confirms_row_count_and_never_retries(tmp_path):
  pa = pytest.importorskip("pyarrow")
  pq = pytest.importorskip("pyarrow.parquet")
  engine = FakeEngine()
  engine._staging_dir = SimpleNamespace(name=str(tmp_path))
  engine._ensure_cursor = lambda: None
  counts = iter([0, 0])
  engine.execute_scalar = lambda sql: next(counts)
  with pytest.raises(RuntimeError, match="did not confirm"):
    list(raw._parquet_write(engine, BATCH, FIELDS, "orders", [[ROW]], "volume",
                            "/Volumes/dbdwh/raw/volume", pa, pq))
  assert len([sql for sql in engine.statements if sql.startswith("COPY INTO ")]) == 1
  assert not any(sql.startswith("REMOVE ") for sql in engine.statements)
  assert list(tmp_path.iterdir()) == []


def test_native_session_restricts_local_staging_and_cleans_up(monkeypatch):
  from pathlib import Path
  from types import SimpleNamespace
  calls = []
  class Cursor:
    def execute(self, sql, *params):
      calls.append((sql, params))
    def close(self):
      pass
  connection = SimpleNamespace(cursor=lambda: Cursor(), close=lambda: None)
  def connect(**kwargs):
    calls.append(kwargs)
    return connection
  system = SimpleNamespace(short_name="dbx", security={
    "server_hostname": "example.com", "http_path": "/sql/1.0/warehouses/example",
    "access_token": "token", "catalog": "dbdwh",
  })
  engine = DatabricksExecutionEngine(system)
  monkeypatch.setattr(engine, "_load_connector", lambda: SimpleNamespace(connect=connect))
  engine.execute_bound("SELECT ?", ["O'Brien"])
  local_path = Path(calls[0]["staging_allowed_local_path"])
  assert calls[0]["use_inline_params"] is False and local_path.is_dir()
  assert calls[1][0] == "USE CATALOG `dbdwh`"
  assert calls[2] == ("SELECT ?", (["O'Brien"],))
  engine.close()
  assert not local_path.exists()
