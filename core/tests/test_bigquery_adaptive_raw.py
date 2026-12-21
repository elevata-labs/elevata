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

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

from metadata.ingestion.batches import NativeBatchInsert, insert_raw_batches
from metadata.rendering.dialects import bigquery_raw


def _batch(names=("id",), types=("INTEGER",)):
  return NativeBatchInsert("raw", "orders", names, types, "INSERT")


class StreamingEngine:
  def __init__(self):
    self.writes = []

  def execute_many(self, sql, rows):
    self.writes.append((sql, list(rows)))


def test_legacy_multi_batch_dispatch_keeps_order_and_counts():
  engine = StreamingEngine()
  assert list(insert_raw_batches(engine, _batch(), [[(1,), (2,)], [], [(3,)]])) == [2, 1]
  assert engine.writes == [("INSERT", [(1,), (2,)]), ("INSERT", [(3,)])]


def test_batch_dispatch_uses_dataset_hook_once_and_reports_confirmed_writes():
  class DatasetEngine(StreamingEngine):
    def insert_batches(self, batch, chunks):
      assert batch.table_name == "orders"
      assert list(chunks) == [[(1,), (2,)], [(3,)]]
      yield 3
      raise RuntimeError("later write failed")

  engine = DatasetEngine()
  counts = insert_raw_batches(engine, _batch(), iter([[(1,), (2,)], [(3,)]]))
  assert next(counts) == 3
  with pytest.raises(RuntimeError, match="later write failed"):
    next(counts)
  assert engine.writes == []


def test_small_bigquery_load_preserves_existing_streaming_chunks(monkeypatch):
  monkeypatch.setattr(bigquery_raw, "PARQUET_MIN_ROWS", 4)
  engine = StreamingEngine()
  assert list(bigquery_raw.insert_relational_batches(engine, _batch(), [[(1,), (2,)], [(3,)]])) == [2, 1]
  assert engine.writes == [("INSERT", [(1,), (2,)]), ("INSERT", [(3,)])]


def test_narrow_bigquery_loads_below_real_threshold_keep_streaming():
  # Cover the measured salesorderheader size and the exact boundary below
  # the row threshold. These narrow rows remain below the memory threshold.
  assert bigquery_raw.PARQUET_MIN_ROWS == 50_000
  for row_count in (29_966, 49_999):
    engine = StreamingEngine()
    chunks = [[(i,) for i in range(start, min(start + 5000, row_count))]
              for start in range(0, row_count, 5000)]
    assert list(bigquery_raw.insert_relational_batches(engine, _batch(), iter(chunks))) == [
      len(chunk) for chunk in chunks
    ]
    assert engine.writes == [("INSERT", chunk) for chunk in chunks]


def test_empty_bigquery_load_never_writes_or_fetches_target():
  engine = StreamingEngine()
  assert list(bigquery_raw.insert_relational_batches(engine, _batch(), [[], []])) == []
  assert engine.writes == []


def test_source_failure_before_transport_choice_produces_no_write():
  engine = StreamingEngine()
  def chunks():
    yield [(1,)]
    raise RuntimeError("source disconnected")
  with pytest.raises(RuntimeError, match="source disconnected"):
    list(bigquery_raw.insert_relational_batches(engine, _batch(), chunks()))
  assert engine.writes == []


class FakeJob:
  def __init__(self, row_count, failure=None):
    self.output_rows = row_count
    self.errors = None
    self.error_result = None
    self.failure = failure

  def result(self):
    if self.failure:
      raise self.failure
    return self


class FakeClient:
  project = "project"

  def __init__(self, schema, pq, fail_at=None, wrong_count=False):
    self.schema = schema
    self.pq = pq
    self.loads = []
    self.gets = []
    self.fail_at = fail_at
    self.wrong_count = wrong_count

  def get_table(self, table_id):
    self.gets.append(table_id)
    return SimpleNamespace(schema=self.schema)

  def load_table_from_file(self, file, table_id, *, size, job_config, job_id, location):
    assert table_id == "project.raw.orders"
    assert location == "EU"
    assert size == Path(file.name).stat().st_size
    assert job_config.source_format == "PARQUET"
    assert job_config.write_disposition == "WRITE_APPEND"
    assert job_config.create_disposition == "CREATE_NEVER"
    assert not job_config.decimal_target_types
    assert job_id.startswith("elevata_raw_parquet_")
    table = self.pq.read_table(file)
    self.loads.append((table, Path(file.name), job_id, job_config.schema))
    failure = RuntimeError("job failed") if len(self.loads) == self.fail_at else None
    count = table.num_rows - 1 if self.wrong_count else table.num_rows
    return FakeJob(count, failure)


@pytest.fixture
def sdk():
  bq = pytest.importorskip("google.cloud.bigquery")
  pa = pytest.importorskip("pyarrow")
  pq = pytest.importorskip("pyarrow.parquet")
  return bq, pa, pq


def _engine(monkeypatch, sdk, fields, **client_options):
  from metadata.rendering.dialects.bigquery import BigQueryExecutionEngine
  _, _, pq = sdk
  client = FakeClient(fields, pq, **client_options)
  engine = BigQueryExecutionEngine(client, location="EU")
  streamer = StreamingEngine()
  monkeypatch.setattr(engine, "execute_many", streamer.execute_many)
  return engine, client, streamer


def test_bigquery_parquet_serializes_exact_types_and_nullability(monkeypatch, sdk):
  bq, pa, _ = sdk
  names = ("id", "amount", "wide", "label", "bytes", "day", "clock",
           "moment", "guid", "flag", "ratio", "loaded_at", "load_run_id")
  types = ("BIGINT", "DECIMAL", "DECIMAL", "STRING", "BINARY", "DATE", "TIME",
           "TIMESTAMP", "UUID", "BOOLEAN", "FLOAT", "TIMESTAMP", "STRING")
  f = bq.SchemaField
  fields = [
    f("id", "INTEGER", mode="REQUIRED"),
    f("amount", "NUMERIC", precision=38, scale=9),
    f("wide", "BIGNUMERIC", precision=38, scale=10),
    f("label", "STRING"), f("bytes", "BYTES"), f("day", "DATE"),
    f("clock", "TIME"), f("moment", "TIMESTAMP"), f("guid", "STRING"),
    f("flag", "BOOLEAN"), f("ratio", "FLOAT"),
    f("loaded_at", "TIMESTAMP", mode="REQUIRED"),
    f("load_run_id", "STRING", mode="REQUIRED"),
  ]
  # Physical order may differ from the prepared insert order.
  engine, client, stream = _engine(monkeypatch, sdk, list(reversed(fields)))
  aware = datetime(2026, 12, 20, 12, 0, 0, 123456,
                   tzinfo=timezone(timedelta(hours=5, minutes=30)))
  naive = datetime(2026, 12, 20, 12, 0, 0, 654321)
  row = (
    2**63 - 1, Decimal("99999999999999999999999999999.123456789"),
    Decimal("-9999999999999999999999999999.1234567890"),
    "München – 東京", memoryview(b"\x00\xff"), date(2026, 12, 20),
    time(23, 59, 59, 999999), aware, UUID(int=1), True, -0.5, naive, "run",
  )
  null_row = (-(2**63),) + (None,) * 10 + (naive, "run")
  monkeypatch.setattr(bigquery_raw, "PARQUET_MIN_ROWS", 2)
  assert list(insert_raw_batches(engine, _batch(names, types), [[row], [null_row]])) == [2]
  assert stream.writes == []
  assert client.gets == ["project.raw.orders"]
  assert len(client.loads) == 1
  table, path, _, load_schema = client.loads[0]
  assert not path.exists() and not path.parent.exists()
  assert table.column_names == list(names)
  assert [field.name for field in load_schema] == list(names)
  assert table.schema.field("id").nullable is False
  assert table.schema.field("amount").type == pa.decimal128(38, 9)
  assert table.schema.field("wide").type == pa.decimal256(38, 10)
  expected = list(row)
  expected[4] = b"\x00\xff"
  expected[7] = aware.astimezone(timezone.utc)
  expected[8] = str(row[8])
  expected[11] = naive.replace(tzinfo=timezone.utc)
  expected_null = list(null_row)
  expected_null[11] = naive.replace(tzinfo=timezone.utc)
  assert table.to_pylist() == [dict(zip(names, expected)), dict(zip(names, expected_null))]


def test_parquet_groups_extraction_chunks_into_one_job(monkeypatch, sdk):
  bq, _, _ = sdk
  engine, client, stream = _engine(monkeypatch, sdk, [bq.SchemaField("id", "INTEGER")])
  # Exercise the exact row threshold with bounded extraction chunks.
  row_count = 50_000
  chunks = ([(i,) for i in range(start, min(start + 5000, row_count))]
            for start in range(0, row_count, 5000))
  assert list(insert_raw_batches(engine, _batch(), chunks)) == [row_count]
  assert stream.writes == [] and len(client.loads) == 1
  assert client.loads[0][0]["id"].to_pylist() == list(range(row_count))


def test_lookahead_memory_budget_can_select_parquet_for_wide_small_load(monkeypatch, sdk):
  bq, _, _ = sdk
  engine, client, stream = _engine(monkeypatch, sdk, [bq.SchemaField("label", "STRING")])
  monkeypatch.setattr(bigquery_raw, "LOOKAHEAD_BYTES", 100)
  assert list(insert_raw_batches(engine, _batch(("label",), ("STRING",)), [[("a"*200,)]])) == [1]
  assert stream.writes == [] and len(client.loads) == 1


def test_parquet_rotates_large_files_and_counts_only_confirmed_jobs(monkeypatch, sdk):
  bq, _, _ = sdk
  engine, client, stream = _engine(monkeypatch, sdk, [bq.SchemaField("id", "INTEGER")])
  monkeypatch.setattr(bigquery_raw, "PARQUET_MIN_ROWS", 2)
  monkeypatch.setattr(bigquery_raw, "PARQUET_FILE_ROWS", 3)
  assert list(insert_raw_batches(engine, _batch(), [[(1,), (2,)], [(3,), (4,)], [(5,)]])) == [4, 1]
  assert [table.num_rows for table, *_ in client.loads] == [4, 1]
  assert len({job_id for _, _, job_id, _ in client.loads}) == 2
  assert stream.writes == []


@pytest.mark.parametrize("fail_at,wrong_count,error", [
  (2, False, "job failed"),
  (None, True, "did not confirm"),
])
def test_load_failure_never_falls_back_or_resubmits(monkeypatch, sdk, fail_at, wrong_count, error):
  bq, _, _ = sdk
  engine, client, stream = _engine(
    monkeypatch, sdk, [bq.SchemaField("id", "INTEGER")], fail_at=fail_at, wrong_count=wrong_count,
  )
  monkeypatch.setattr(bigquery_raw, "PARQUET_MIN_ROWS", 1)
  monkeypatch.setattr(bigquery_raw, "PARQUET_FILE_ROWS", 1)
  counts = insert_raw_batches(engine, _batch(), [[(1,)], [(2,)], [(3,)]])
  if fail_at == 2:
    assert next(counts) == 1
  with pytest.raises(RuntimeError, match=error):
    next(counts)
  assert len(client.loads) == (2 if fail_at == 2 else 1)
  assert all(not path.exists() and not path.parent.exists() for _, path, *_ in client.loads)
  assert stream.writes == []


def test_unsupported_schema_stays_with_streaming_before_first_write(monkeypatch, sdk):
  bq, _, _ = sdk
  engine, client, stream = _engine(monkeypatch, sdk, [bq.SchemaField("amount", "BIGNUMERIC")])
  monkeypatch.setattr(bigquery_raw, "PARQUET_MIN_ROWS", 1)
  rows = [(Decimal("1.2345"),)]
  assert list(insert_raw_batches(engine, _batch(("amount",), ("DECIMAL",)), [rows])) == [1]
  assert client.loads == []
  assert stream.writes == [("INSERT", rows)]


def test_parquet_column_mismatch_fails_before_any_write(monkeypatch, sdk):
  bq, _, _ = sdk
  engine, client, stream = _engine(monkeypatch, sdk, [bq.SchemaField("other", "INTEGER")])
  monkeypatch.setattr(bigquery_raw, "PARQUET_MIN_ROWS", 1)
  with pytest.raises(ValueError, match="target columns"):
    list(insert_raw_batches(engine, _batch(), [[(1,)]]))
  assert client.loads == [] and stream.writes == []


@pytest.mark.parametrize("bad_value", [Decimal("1.234"), Decimal("100.00"), 1.5])
def test_parquet_decimal_conversion_never_silently_rounds_or_retries(monkeypatch, sdk, bad_value):
  bq, _, _ = sdk
  engine, client, stream = _engine(monkeypatch, sdk, [bq.SchemaField("amount", "NUMERIC", precision=4, scale=2)])
  monkeypatch.setattr(bigquery_raw, "PARQUET_MIN_ROWS", 1)
  with pytest.raises(ValueError, match="without loss"):
    list(insert_raw_batches(engine, _batch(("amount",), ("DECIMAL",)), [[(bad_value,)]]))
  assert client.loads == [] and stream.writes == []


def test_parquet_rotates_at_file_byte_budget(monkeypatch, sdk):
  bq, _, _ = sdk
  engine, client, stream = _engine(monkeypatch, sdk, [bq.SchemaField("id", "INTEGER")])
  monkeypatch.setattr(bigquery_raw, "PARQUET_MIN_ROWS", 1)
  monkeypatch.setattr(bigquery_raw, "PARQUET_FILE_BYTES", 1)
  assert list(insert_raw_batches(engine, _batch(), [[(1,)], [(2,)]])) == [1, 1]
  assert len(client.loads) == 2 and stream.writes == []


def test_parquet_submission_error_does_not_retry_or_fall_back(monkeypatch, sdk):
  bq, _, _ = sdk
  engine, client, stream = _engine(monkeypatch, sdk, [bq.SchemaField("id", "INTEGER")])
  monkeypatch.setattr(bigquery_raw, "PARQUET_MIN_ROWS", 1)
  submitted = []

  def fail(file, table_id, **kwargs):
    submitted.append(Path(file.name))
    raise RuntimeError("ambiguous upload response")

  monkeypatch.setattr(client, "load_table_from_file", fail)
  with pytest.raises(RuntimeError, match="ambiguous upload"):
    list(insert_raw_batches(engine, _batch(), [[(1,)], [(2,)]]))
  assert len(submitted) == 1 and not submitted[0].parent.exists()
  assert stream.writes == []
