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

from contextlib import nullcontext
from copy import deepcopy
from types import SimpleNamespace
import unittest

from metadata.ingestion.extraction import (
  applies_increment_filter, require_native_relational_full_extraction,
  validate_source_extraction_mode,
)


class Rows(list):
  def all(self):
    return self

  def filter(self, **filters):
    return Rows(row for row in self if all(getattr(row, k, None) == v for k, v in filters.items()))

  def order_by(self, *fields):
    return Rows(sorted(self, key=lambda row: tuple(getattr(row, key, 0) for key in fields)))

  def values_list(self, *keys):
    return [tuple(getattr(row, key) for key in keys) for row in self]


def _source_target():
  source = SimpleNamespace(
    pk=12, active=True, integrate=True, generate_raw_table=True,
    source_system=SimpleNamespace(type="mssql", short_name="src", include_ingest="native"),
    incremental=True, schema_name="dbo", source_dataset_name="orders",
    source_columns=Rows([
      SimpleNamespace(source_column_name="id", integrate=True, ordinal_position=1),
      SimpleNamespace(source_column_name="year_no", integrate=False, ordinal_position=2),
    ]),
    portable_static_filter={"version": 1, "expression": {
      "type": "comparison", "operator": "=", "left": {"type": "column", "name": "year_no"},
      "right": {"type": "literal", "value": 2026},
    }},
    portable_increment_filter={"version": 1, "expression": {
      "type": "comparison", "operator": ">", "left": {"type": "column", "name": "id"},
      "right": {"type": "runtime_value", "name": "delta_cutoff"},
    }},
  )
  target = SimpleNamespace(
    pk=11, id=11, active=True, effective_materialization_type="table",
    target_schema=SimpleNamespace(schema_name="raw", short_name="raw"),
    target_dataset_name="orders",
    input_links=Rows([SimpleNamespace(source_dataset_id=source.pk, upstream_target_dataset_id=None, active=True)]),
    target_columns=Rows([SimpleNamespace(
      id=1, active=True, ordinal_position=1, target_column_name="id", datatype="INTEGER",
      system_role="", nullable=True, max_length=None, decimal_precision=None, decimal_scale=None,
    )]),
  )
  return source, target


class ExtractionContractTests(unittest.TestCase):
  def test_full_extraction_bypasses_only_increment_mode_without_mutating_source(self):
    source, target = _source_target()
    before = deepcopy(source)
    self.assertTrue(applies_increment_filter(source))
    self.assertFalse(applies_increment_filter(source, "full"))
    require_native_relational_full_extraction(source_dataset=source, target_dataset=target)
    self.assertTrue(applies_increment_filter(source))
    self.assertEqual(source, before)

  def test_invalid_mode_not_interpreted_as_full(self):
    for mode in (None, True, "", "FULL", "force"):
      with self.subTest(mode=mode), self.assertRaises(ValueError):
        validate_source_extraction_mode(mode)

  def test_external_file_api_and_inactive_source_are_not_qualified(self):
    for kind in ("csv", "rest", "excel", "graphql"):
      source, target = _source_target()
      source.source_system.type = kind
      with self.subTest(kind=kind), self.assertRaises(ValueError):
        require_native_relational_full_extraction(source_dataset=source, target_dataset=target)
    for attribute, value in (("active", False), ("integrate", False), ("generate_raw_table", False)):
      source, target = _source_target()
      setattr(source, attribute, value)
      with self.subTest(attribute=attribute), self.assertRaises(ValueError):
        require_native_relational_full_extraction(source_dataset=source, target_dataset=target)
    source, target = _source_target()
    source.source_system.include_ingest = "external"
    with self.assertRaises(ValueError):
      require_native_relational_full_extraction(source_dataset=source, target_dataset=target)

  def test_rejects_nonraw_inactive_or_ambiguous_mappings(self):
    for field, value in (("active", False), ("effective_materialization_type", "view")):
      source, target = _source_target()
      setattr(target, field, value)
      with self.subTest(field=field), self.assertRaises(ValueError):
        require_native_relational_full_extraction(source_dataset=source, target_dataset=target)
    source, target = _source_target()
    target.target_schema.short_name = "rawcore"
    with self.assertRaises(ValueError):
      require_native_relational_full_extraction(source_dataset=source, target_dataset=target)
    for bad_link in (
      SimpleNamespace(source_dataset_id=99, upstream_target_dataset_id=None, active=True),
      SimpleNamespace(source_dataset_id=12, upstream_target_dataset_id=None, active=False),
    ):
      source, target = _source_target()
      target.input_links = Rows([bad_link])
      with self.assertRaises(ValueError):
        require_native_relational_full_extraction(source_dataset=source, target_dataset=target)

  def test_retained_second_raw_input_is_not_silently_excluded(self):
    source, target = _source_target()
    target.input_links.append(SimpleNamespace(source_dataset_id=99, upstream_target_dataset_id=None, active=False))
    with self.assertRaises(ValueError):
      require_native_relational_full_extraction(source_dataset=source, target_dataset=target)


def test_full_render_keeps_static_filter_and_normal_render_unchanged():
  from metadata.rendering.builder import (
    build_source_dataset_select_sql, source_increment_filter_uses_delta_cutoff,
  )
  from metadata.rendering.dialects.duckdb import DuckDBDialect
  source, _ = _source_target()
  dialect = DuckDBDialect()
  before = deepcopy(source)
  configured = build_source_dataset_select_sql(source, dialect=dialect, source_column_names=["id"])
  full = build_source_dataset_select_sql(
    source, dialect=dialect, source_column_names=["id"], extraction_mode="full",
  )
  assert "{{DELTA_CUTOFF}}" in configured
  assert "{{DELTA_CUTOFF}}" not in full
  assert "year_no" in full and "2026" in full and "WHERE" in full
  assert " > " not in full
  assert not source_increment_filter_uses_delta_cutoff(source, extraction_mode="full")
  assert source_increment_filter_uses_delta_cutoff(source)
  assert build_source_dataset_select_sql(source, dialect=dialect, source_column_names=["id"]) == configured
  assert source == before


def test_full_render_rejects_invalid_static_filter():
  import pytest
  from metadata.rendering.builder import build_source_dataset_select_sql
  from metadata.rendering.dialects.duckdb import DuckDBDialect
  source, _ = _source_target()
  source.portable_static_filter["expression"]["left"]["name"] = "missing"
  with pytest.raises(ValueError, match="unknown SourceDataset column"):
    build_source_dataset_select_sql(
      source, dialect=DuckDBDialect(), source_column_names=["id"], extraction_mode="full",
    )


def _run_mock_ingestion(monkeypatch, *, mode, drop=True, stream_failure=False, write_failure=False):
  """Exercise the common landing path without any target transaction capability."""
  from metadata.ingestion import native_raw
  from metadata.rendering.dialects.duckdb import DuckDBDialect
  source, target = _source_target()
  source_dialect = DuckDBDialect()
  source_before = deepcopy(source)
  events, queries, logs, cutoff_calls = [], [], [], []

  def source_sql(sql):
    queries.append(str(sql))
    def rows():
      yield (1,)
      yield (2,)
      if stream_failure:
        raise RuntimeError("source disconnected")
      yield (3,)
    return rows()

  class NativeEngine:
    # Deliberately provides no target-wide transaction or special snapshot API.
    def execute(self, sql):
      events.append(("sql", sql))

    def insert_batch(self, batch, rows):
      events.append(("batch", tuple(rows)))
      if write_failure:
        raise RuntimeError("write failed")
      assert batch.column_names == ("id",)
      return len(rows)

  dialect = SimpleNamespace(
    render_drop_table_if_exists=lambda **kw: "DROP" if drop else None,
    render_create_table_if_not_exists=lambda td: "CREATE",
    render_truncate_table=lambda **kw: "TRUNCATE",
    param_placeholder=lambda: "?",
    render_insert_values_statement=lambda *args, **kw: "INSERT",
    render_insert_load_run_log=lambda **kw: "LOG",
  )
  fake_source = SimpleNamespace(dialect=SimpleNamespace(name="duckdb"),
                                connect=lambda: nullcontext(SimpleNamespace(execute=source_sql)))
  monkeypatch.setattr(native_raw, "engine_for_source_system", lambda **kw: fake_source)
  monkeypatch.setattr(native_raw, "get_active_dialect", lambda name: source_dialect)
  monkeypatch.setattr(native_raw, "resolve_delta_cutoff_for_source_dataset",
                      lambda **kw: cutoff_calls.append(kw) or 42)
  monkeypatch.setattr(native_raw, "ensure_target_schema_once",
                      lambda **kw: events.append(("schema", kw["schema_name"])))
  monkeypatch.setattr(native_raw, "ensure_load_run_log_table_once", lambda **kw: None)
  monkeypatch.setattr(native_raw, "build_load_run_log_row", lambda **kw: logs.append(kw) or {})

  def run():
    return native_raw.ingest_raw_relational(
      source_dataset=source, td=target, target_system=SimpleNamespace(short_name="dwh"),
      dialect=dialect, profile=SimpleNamespace(name="dev"), batch_run_id="batch",
      load_run_id="load", chunk_size=2, target_engine=NativeEngine(), extraction_mode=mode,
    )
  return run, events, queries, logs, cutoff_calls, source, source_before


def test_full_extraction_reuses_configured_raw_ddl_and_native_batches(monkeypatch):
  expected = [
    ("schema", "raw"), ("sql", "DROP"), ("sql", "CREATE"),
    ("batch", ((1,), (2,))), ("batch", ((3,),)), ("sql", "LOG"),
  ]
  for mode in ("configured", "full"):
    run, events, queries, logs, cutoff_calls, source, before = _run_mock_ingestion(
      monkeypatch, mode=mode,
    )
    result = run()
    assert result["rows_affected"] == 3 and result["status"] == "success"
    assert events == expected
    assert "year_no" in queries[0] and "2026" in queries[0]
    assert "{{DELTA_CUTOFF}}" not in queries[0]
    assert source == before
    if mode == "full":
      assert result["source_extraction_mode"] == "full"
      assert " > " not in queries[0] and not cutoff_calls
      assert logs[0]["ingest_mode"] == "full" and logs[0]["delta_cutoff"] is None
    else:
      assert " > " in queries[0] and "42" in queries[0] and len(cutoff_calls) == 1
      assert logs[0]["ingest_mode"] == "incremental" and logs[0]["delta_cutoff"] == 42


def test_full_extraction_reuses_normal_truncate_fallback(monkeypatch):
  for mode in ("configured", "full"):
    run, events, _, _, _, _, _ = _run_mock_ingestion(monkeypatch, mode=mode, drop=False)
    assert run()["status"] == "success"
    assert events[:3] == [("schema", "raw"), ("sql", "CREATE"), ("sql", "TRUNCATE")]
    assert ("sql", "DROP") not in events


def test_full_extraction_keeps_existing_ingestion_failure_semantics(monkeypatch):
  import pytest

  for mode in ("configured", "full"):
    for options, message in (
      ({"stream_failure": True}, "source disconnected"),
      ({"write_failure": True}, "write failed"),
    ):
      run, events, _, logs, _, _, _ = _run_mock_ingestion(monkeypatch, mode=mode, **options)
      with pytest.raises(RuntimeError, match=message):
        run()
      # The original failure is propagated to the existing dependency
      # scheduler. There is no success, retry, or old-snapshot restoration.
      assert events == [
        ("schema", "raw"), ("sql", "DROP"), ("sql", "CREATE"),
        ("batch", ((1,), (2,))), ("sql", "LOG"),
      ]
      assert [entry["status"] for entry in logs] == ["error"]
      assert logs[0]["rows_affected"] == (2 if options.get("stream_failure") else 0)
      assert message in logs[0]["error_message"]


def test_full_file_dispatch_does_not_fall_back_to_configured_ingestion():
  import pytest
  from metadata.ingestion.connectors import ingest_raw_for_source_dataset
  source, target = _source_target()
  source.source_system.type = "csv"
  with pytest.raises(ValueError, match="supported native relational source"):
    ingest_raw_for_source_dataset(
      source_dataset=source, td=target, target_system=None, dialect=None, profile=None,
      batch_run_id="b", load_run_id="l", extraction_mode="full",
    )
