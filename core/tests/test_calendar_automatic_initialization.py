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

from metadata.services.calendar_generation import CalendarRange, plan_calendar_load
from metadata.services.calendar_runtime import execute_calendar_dataset


class CalendarDialect:
  CALENDAR_INSERT_BATCH_SIZE = 50
  CALENDAR_INSERT_MAX_ROWS = 100
  CALENDAR_INSERT_MAX_SQL_BYTES = None

  def render_calendar_insert_rows(self, **kwargs):
    return f"INSERT {len(kwargs['rows'])}"


class FakeEngine:
  def __init__(self):
    self.statements = []

  def execute(self, statement):
    self.statements.append(statement)


def _calendar():
  return SimpleNamespace(
    generated_dataset=SimpleNamespace(
      target_schema=SimpleNamespace(schema_name='bizcore'),
      target_dataset_name='dim_calendar',
    ),
    retention='keep_history', fiscal_enabled=False, fiscal_start_month=None,
  )


@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_empty_calendar_initializes_on_first_normal_load(_verify):
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 2))
  engine = FakeEngine()
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, ['calendar_date'])):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        side_effect=[(None, None), (required.start, required.end)]):
      result = execute_calendar_dataset(
        definition=_calendar(), engine=engine, dialect=CalendarDialect(),
        reference_year=2026,
      )
  assert result.operation == 'initialize'
  assert result.rows_inserted == 2
  assert engine.statements == ['INSERT 2']


@patch("metadata.services.calendar_runtime.verify_calendar_content")
def test_complete_calendar_is_no_op(_verify):
  required = CalendarRange(date(2026, 1, 1), date(2026, 1, 2))
  engine = FakeEngine()
  with patch('metadata.services.calendar_runtime.prepare_calendar_runtime',
      return_value=(required, ['calendar_date'])):
    with patch('metadata.services.calendar_runtime._existing_bounds',
        side_effect=[(required.start, required.end), (required.start, required.end)]):
      result = execute_calendar_dataset(
        definition=_calendar(), engine=engine, dialect=CalendarDialect(),
        reference_year=2026,
      )
  assert result.operation == 'unchanged'
  assert result.rows_inserted == 0
  assert engine.statements == []


def test_empty_calendar_plan_never_requires_explicit_rebuild():
  required = CalendarRange(date(2026, 1, 1), date(2026, 12, 31))
  plan = plan_calendar_load(required=required, existing_min=None, existing_max=None)
  assert plan.append == (required,)
  assert plan.rebuild is False
