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

from datetime import date
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from metadata.services.calendar_generation import CalendarRange
from metadata.services.calendar_runtime import execute_calendar_dataset, verify_calendar_content
from metadata.rendering.dialects.base import SqlDialect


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
