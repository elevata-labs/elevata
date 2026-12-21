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

from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from metadata.services.calendar_generation import CalendarRange, iter_calendar_rows
from metadata.services.calendar_runtime import (
  _calendar_insert_statements, execute_calendar_dataset, verify_calendar_content,
)
from metadata.rendering.dialects.base import SqlDialect
from metadata.rendering.dialects.bigquery import BigQueryDialect
from metadata.rendering.dialects.databricks import DatabricksDialect


class CalendarDialect(SqlDialect):
  def quote_ident(self, name):
    return '"' + name.replace('"', '""') + '"'

  def render_physical_type(self, *, canonical, max_length=None, precision=None,
      scale=None, strict=True):
    return canonical

  def render_create_schema_if_not_exists(self, schema):
    return f'CREATE SCHEMA IF NOT EXISTS {self.quote_ident(schema)}'

  def render_table_identifier(self, schema, name):
    return f'"{schema}"."{name}"'

  def render_identifier(self, name):
    return f'"{name}"'

  def render_literal(self, value):
    if isinstance(value, date):
      return f"DATE '{value.isoformat()}'"
    if isinstance(value, bool):
      return 'TRUE' if value else 'FALSE'
    if isinstance(value, (int, float)):
      return str(value)
    return "'" + str(value).replace("'", "''") + "'"

  def render_truncate_table(self, schema, table):
    return f'TRUNCATE TABLE {self.render_table_identifier(schema, table)}'


class FakeEngine:
  def __init__(self):
    self.sql = []

  def execute(self, sql):
    self.sql.append(sql)


def _definition(retention='keep_history'):
  dataset = SimpleNamespace(
    target_schema=SimpleNamespace(schema_name='bizcore'),
    target_dataset_name='dim_calendar',
  )
  return SimpleNamespace(generated_dataset=dataset, retention=retention,
    fiscal_enabled=False, fiscal_start_month=None)


def test_calendar_schema_queries_use_canonical_date_column():
  dialect = CalendarDialect()
  bounds = dialect.render_calendar_bounds(schema='bizcore', table='dim_calendar')
  rows = dialect.render_calendar_existing_rows(
    schema='bizcore', table='dim_calendar', columns=['calendar_date', 'calendar_code'],
  )
  prune = dialect.render_calendar_prune(
    schema='bizcore', table='dim_calendar',
    start=date(2026, 1, 1), end=date(2026, 12, 31),
  )
  for statement in (bounds, rows, prune):
    assert '"calendar_date"' in statement
    assert '"date"' not in statement


def test_sql_rendering_escapes_identifiers_and_uses_calendar_dates():
  dialect = CalendarDialect()
  sql = dialect.render_calendar_insert_rows(
    schema='bizcore', table='dim_calendar', columns=['calendar_date', 'day_name'],
    rows=[{'calendar_date': date(2026, 1, 1), 'day_name': "New Year's Day"}],
  )
  assert '"calendar_date"' in sql
  assert "DATE '2026-01-01'" in sql
  assert "New Year''s Day" in sql


@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_normal_load_only_appends_missing_dates(_verify):
  engine = FakeEngine()
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 3))
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, ['calendar_date'])):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        side_effect=[(date(2026, 1, 1), date(2026, 1, 2)),
          (date(2026, 1, 1), date(2026, 1, 3))]):
      result = execute_calendar_dataset(definition=_definition(),
        engine=engine, dialect=CalendarDialect(), reference_year=2026)
  assert result.rows_inserted == 1
  assert len(engine.sql) == 1
  assert 'TRUNCATE' not in engine.sql[0]
  assert "DATE '2026-01-03'" in engine.sql[0]


@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_explicit_rebuild_repairs_invalid_existing_calendar(_verify):
  engine = FakeEngine()
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 2))
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, ['calendar_date'])):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        return_value=(date(2026, 1, 1), date(2026, 1, 2))) as bounds:
      result = execute_calendar_dataset(definition=_definition(),
        engine=engine, dialect=CalendarDialect(), initialize=True, reference_year=2026)
  assert result.operation == 'rebuild'
  assert engine.sql[0].startswith('TRUNCATE TABLE')
  assert result.rows_inserted == 2
  # Only post-rebuild validation inspects existing physical Calendar rows.
  assert bounds.call_count == 1


@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_prune_only_with_explicit_retention_policy(_verify):
  engine = FakeEngine()
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 2))
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, ['calendar_date'])):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        side_effect=[(date(2025, 1, 1), date(2026, 1, 2)),
          (date(2026, 1, 1), date(2026, 1, 2))]):
      execute_calendar_dataset(definition=_definition('prune_to_range'),
        engine=engine, dialect=CalendarDialect(), reference_year=2026)
  assert len(engine.sql) == 1
  assert 'DELETE FROM' in engine.sql[0]


def test_calendar_detects_physical_range_gap_before_appending():
  from django.core.exceptions import ValidationError
  from metadata.services.calendar_runtime import _existing_bounds
  engine = SimpleNamespace(fetch_all=lambda sql: [(2, 2, date(2026, 1, 1), date(2026, 1, 3))])
  with pytest.raises(ValidationError, match='missing dates'):
    _existing_bounds(engine=engine, dialect=CalendarDialect(),
      schema='bizcore', table='dim_calendar')


def test_calendar_content_fails_closed_on_stale_fiscal_values():
  from django.core.exceptions import ValidationError
  from metadata.services.calendar_generation import calendar_row
  import pytest
  day = date(2026, 4, 1)
  original = calendar_row(day, fiscal_start_month=4)
  columns = ['calendar_date', 'fiscal_month', 'fiscal_year']
  engine = SimpleNamespace(fetch_all=lambda sql: [tuple(original[name] for name in columns)])
  with pytest.raises(ValidationError, match='fiscal_month'):
    verify_calendar_content(
      engine=engine, dialect=CalendarDialect(), schema='bizcore',
      table='dim_calendar', columns=columns, fiscal_start_month=7,
    )


def test_calendar_content_accepts_matching_generated_values():
  from metadata.services.calendar_generation import calendar_row
  day = date(2026, 4, 1)
  original = calendar_row(day, fiscal_start_month=7)
  columns = ['calendar_date', 'fiscal_month', 'fiscal_year', 'weekend_flag', 'iso_week_year']
  engine = SimpleNamespace(fetch_all=lambda sql: [tuple(original[name] for name in columns)])
  verify_calendar_content(
    engine=engine, dialect=CalendarDialect(), schema='bizcore',
    table='dim_calendar', columns=columns, fiscal_start_month=7,
  )


@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_post_write_attribute_validation_happens_before_prune(_verify):
  from django.core.exceptions import ValidationError
  engine = FakeEngine()
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 2))
  _verify.side_effect = [None, ValidationError('written Calendar attributes are incorrect')]
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, ['calendar_date'])):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        return_value=(date(2025, 1, 1), required.end)):
      with pytest.raises(ValidationError, match='written Calendar attributes'):
        execute_calendar_dataset(definition=_definition('prune_to_range'),
          engine=engine, dialect=CalendarDialect(), reference_year=2026)
  # No pruning occurs when a post-insert integrity check fails.
  assert engine.sql == []
  assert _verify.call_count == 2


@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_rebuild_verifies_generated_values_after_insert(_verify):
  engine = FakeEngine()
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 2))
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, ['calendar_date'])):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        return_value=(required.start, required.end)):
      execute_calendar_dataset(definition=_definition(), engine=engine,
        dialect=CalendarDialect(), initialize=True, reference_year=2026)
  _verify.assert_called_once()


@pytest.mark.parametrize('dialect_cls,day_count,fiscal_month,expected_jobs,initialize', [
  (BigQueryDialect, 2922, None, 3, False),
  (BigQueryDialect, 2922, 4, 3, False),
  (BigQueryDialect, 1461, None, 2, False),
  (DatabricksDialect, 2922, None, 3, False),
  (DatabricksDialect, 2922, 4, 3, False),
  (DatabricksDialect, 1461, None, 2, False),
  (DatabricksDialect, 2922, None, 3, True),
  (DatabricksDialect, 2922, 4, 3, True),
  (DatabricksDialect, 1461, None, 2, True),
])
@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_native_calendar_batches_preserve_all_generated_rows(
    _verify, dialect_cls, day_count, fiscal_month, expected_jobs, initialize):
  engine = FakeEngine()
  dialect = dialect_cls()
  start = date(2020, 1, 1)
  required = CalendarRange(start, start + timedelta(days=day_count - 1))
  rows = list(iter_calendar_rows(required, fiscal_start_month=fiscal_month))
  columns = list(rows[0])
  definition = _definition()
  definition.fiscal_enabled = fiscal_month is not None
  definition.fiscal_start_month = fiscal_month
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, columns)):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        side_effect=([] if initialize else [(None, None)]) + [(required.start, required.end)]):
      result = execute_calendar_dataset(
        definition=definition, engine=engine, dialect=dialect, reference_year=2026,
        initialize=initialize,
      )
  assert result.rows_inserted == day_count
  assert result.operation == ('rebuild' if initialize else 'initialize')
  prefix = [dialect.render_truncate_table(schema='bizcore', table='dim_calendar')] if initialize else []
  assert len(engine.sql) == expected_jobs + len(prefix)
  assert engine.sql == prefix + [
    dialect.render_calendar_insert_rows(
      schema='bizcore', table='dim_calendar', columns=columns, rows=rows[i:i+1000],
    )
    for i in range(0, day_count, 1000)
  ]
  assert all(len(sql.encode('utf-8')) <= 512 * 1024 for sql in engine.sql)
  assert result.sql_length == sum(map(len, engine.sql))
  _verify.assert_called_once()


@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_default_dialect_keeps_conservative_batch_size(_verify):
  engine = FakeEngine()
  dialect = CalendarDialect()
  required = CalendarRange(date(2026, 1, 1), date(2026, 4, 11))
  rows = list(iter_calendar_rows(required))
  assert len(rows) == 101
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, ['calendar_date'])):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        side_effect=[(None, None), (required.start, required.end)]):
      result = execute_calendar_dataset(
        definition=_definition(), engine=engine, dialect=dialect, reference_year=2026,
      )
  assert result.rows_inserted == 101
  assert engine.sql == [
    dialect.render_calendar_insert_rows(
      schema='bizcore', table='dim_calendar', columns=['calendar_date'], rows=rows[i:i+50],
    )
    for i in range(0, 101, 50)
  ]


@pytest.mark.parametrize('dialect,batch_size', [
  (CalendarDialect(), 101),
  (BigQueryDialect(), 1001),
  (BigQueryDialect(), 0),
  (BigQueryDialect(), 1.5),
  (BigQueryDialect(), True),
  (DatabricksDialect(), 1001),
  (DatabricksDialect(), 0),
])
def test_invalid_calendar_batch_override_fails_before_rebuild(dialect, batch_size):
  engine = FakeEngine()
  with pytest.raises(ValueError, match='Calendar insert batch size'):
    execute_calendar_dataset(
      definition=_definition(), engine=engine, dialect=dialect,
      initialize=True, batch_size=batch_size,
    )
  assert engine.sql == []


@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_bigquery_explicit_smaller_batch_override_is_respected(_verify):
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 5))
  engine = FakeEngine()
  dialect = BigQueryDialect()
  rows = list(iter_calendar_rows(required))
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, ['calendar_date'])):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        side_effect=[(None, None), (required.start, required.end)]):
      result = execute_calendar_dataset(
        definition=_definition(), engine=engine, dialect=dialect, batch_size=2,
      )
  assert result.rows_inserted == 5
  assert engine.sql == [
    dialect.render_calendar_insert_rows(
      schema='bizcore', table='dim_calendar', columns=['calendar_date'], rows=rows[i:i+2],
    )
    for i in range(0, 5, 2)
  ]


def test_calendar_sql_budget_counts_utf8_and_preserves_every_row():
  dialect = BigQueryDialect()
  # A non-ASCII identifier forces the byte and character counts to differ.
  kwargs = dict(schema='bizcore', table='dim_ä', columns=['calendar_date'])
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 4))
  rows = tuple(iter_calendar_rows(required))
  full_sql = dialect.render_calendar_insert_rows(**kwargs, rows=rows)
  dialect.CALENDAR_INSERT_MAX_SQL_BYTES = len(full_sql)
  assert len(full_sql.encode('utf-8')) > dialect.CALENDAR_INSERT_MAX_SQL_BYTES
  statements = list(_calendar_insert_statements(dialect=dialect, **kwargs, rows=rows))
  assert [count for _, count in statements] == [2, 2]
  assert [sql for sql, _ in statements] == [
    dialect.render_calendar_insert_rows(**kwargs, rows=rows[:2]),
    dialect.render_calendar_insert_rows(**kwargs, rows=rows[2:]),
  ]
  assert all(len(sql.encode('utf-8')) <= dialect.CALENDAR_INSERT_MAX_SQL_BYTES
    for sql, _ in statements)


def test_single_oversized_calendar_row_is_rejected():
  dialect = BigQueryDialect()
  dialect.CALENDAR_INSERT_MAX_SQL_BYTES = 1
  day = date(2026, 1, 1)
  rows = tuple(iter_calendar_rows(CalendarRange(day, day)))
  with pytest.raises(ValueError, match='single Calendar insert row'):
    list(_calendar_insert_statements(
      dialect=dialect, schema='bizcore', table='dim_calendar',
      columns=['calendar_date'], rows=rows,
    ))


@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_failed_calendar_batch_does_not_prune_or_report_success(_verify):
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 5))
  engine = FakeEngine()
  dialect = BigQueryDialect()

  def execute(statement):
    engine.sql.append(statement)
    if len(engine.sql) == 2:
      raise RuntimeError('insert failed')

  engine.execute = execute
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, ['calendar_date'])):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        return_value=(date(2025, 12, 31), date(2026, 1, 1))) as bounds:
      with pytest.raises(RuntimeError, match='insert failed'):
        execute_calendar_dataset(
          definition=_definition('prune_to_range'), engine=engine, dialect=dialect,
          batch_size=2,
        )
  assert len(engine.sql) == 2
  assert all(sql.startswith('INSERT') for sql in engine.sql)
  _verify.assert_called_once()  # Pre-write verification only.
  bounds.assert_called_once()


@pytest.mark.parametrize('dialect_cls', [BigQueryDialect, DatabricksDialect])
@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_calendar_runtime_counts_rows_and_sql_after_budget_split(_verify, dialect_cls):
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 4))
  rows = tuple(iter_calendar_rows(required))
  columns = ['calendar_date']
  dialect = dialect_cls()
  engine = FakeEngine()
  kwargs = dict(schema='bizcore', table='dim_calendar', columns=columns)
  first = dialect.render_calendar_insert_rows(**kwargs, rows=rows[:2])
  second = dialect.render_calendar_insert_rows(**kwargs, rows=rows[2:])
  dialect.CALENDAR_INSERT_MAX_SQL_BYTES = max(
    len(sql.encode('utf-8')) for sql in (first, second)
  )
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, columns)):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        side_effect=[(None, None), (required.start, required.end)]):
      result = execute_calendar_dataset(
        definition=_definition(), engine=engine, dialect=dialect,
      )
  assert engine.sql == [first, second]
  assert result.rows_inserted == 4
  assert result.sql_length == len(first) + len(second)
  _verify.assert_called_once()
