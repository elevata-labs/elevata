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

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from itertools import islice

from django.core.exceptions import ValidationError

from metadata.models import CalendarDefinition
from metadata.services.calendar_contracts import CALENDAR_COLUMNS, FISCAL_COLUMNS
from metadata.services.calendar_generation import (
  calendar_row, iter_calendar_rows, plan_calendar_load, required_range,
)


@dataclass(frozen=True)
class CalendarRuntimeResult:
  rows_inserted: int
  sql_length: int
  operation: str
  requested_start: date
  requested_end: date


def calendar_for_dataset(target_dataset):
  """Resolve the explicitly owned generator, not a field-name heuristic."""
  return CalendarDefinition.objects.filter(
    generated_dataset_id=target_dataset.pk,
  ).select_related('generated_dataset__target_schema').first()


def _active_columns(definition):
  dataset = definition.generated_dataset
  expected = CALENDAR_COLUMNS + (FISCAL_COLUMNS if definition.fiscal_enabled else ())
  existing = {
    col.target_column_name: col for col in dataset.target_columns.all()
    if col.active
  }
  for name, datatype in expected:
    col = existing.get(name)
    if col is None or col.datatype != datatype:
      raise ValidationError(
        f'Calendar column {name} must be initialized with datatype {datatype} before loading.'
      )
  if existing['calendar_date'].system_role != 'business_key':
    raise ValidationError('Calendar Date must be the existing business_key row identifier.')
  if not dataset.active or dataset.target_schema.short_name != 'bizcore':
    raise ValidationError('Generated Calendar must be an active Bizcore dataset.')
  if dataset.materialization_type != 'table':
    raise ValidationError('Generated Calendar must materialize as a table.')
  return [name for name, _ in expected]


def prepare_calendar_runtime(*, definition, reference_year: int):
  """Validate source metadata and calculate a deterministic execution range."""
  if not definition.active:
    raise ValidationError('Reactivate Calendar Definition before running a Calendar load.')
  definition.full_clean()
  if not definition.generated_dataset_id:
    raise ValidationError('Bind a Bizcore Calendar dataset before running a Calendar load.')
  columns = _active_columns(definition)
  span = required_range(
    range_mode=definition.range_mode,
    reference_year=reference_year,
    past_years=definition.past_years,
    future_years=definition.future_years,
    start_year=definition.start_year,
    end_year=definition.end_year,
  )
  return span, columns


def _coerce_date(value):
  if value is None:
    return None
  if isinstance(value, datetime):
    return value.date()
  if isinstance(value, date):
    return value
  return date.fromisoformat(str(value)[:10])


def _existing_bounds(*, engine, dialect, schema, table):
  rows = engine.fetch_all(dialect.render_calendar_bounds(schema=schema, table=table))
  if len(rows) != 1 or len(rows[0]) != 4:
    raise ValidationError('Cannot verify Calendar row integrity; inspect the target table.')
  count, distinct_count, minimum, maximum = rows[0]
  count, distinct_count = int(count), int(distinct_count)
  minimum, maximum = _coerce_date(minimum), _coerce_date(maximum)
  if count == 0:
    return None, None
  if minimum is None or maximum is None or count != distinct_count:
    raise ValidationError('Calendar dates are null or duplicated; Initialize/Rebuild is required.')
  if count != (maximum - minimum).days + 1:
    raise ValidationError('Calendar has missing dates; Initialize/Rebuild is required.')
  return minimum, maximum


def _same_calendar_value(actual, expected):
  """Compare adapter-returned SQL scalars to canonical Python calendar scalars."""
  if actual is None:
    return False
  if isinstance(expected, date):
    try:
      return _coerce_date(actual) == expected
    except (TypeError, ValueError):
      return False
  if isinstance(expected, bool):
    if isinstance(actual, bool):
      return actual == expected
    if isinstance(actual, (int, Decimal)):
      return actual in (0, 1) and bool(actual) == expected
    if isinstance(actual, str):
      return actual.strip().lower() in ({'true', '1'} if expected else {'false', '0'})
    return False
  if isinstance(expected, int):
    try:
      return Decimal(str(actual)) == expected
    except (ValueError, ArithmeticError):
      return False
  return str(actual) == expected


def verify_calendar_content(*, engine, dialect, schema, table, columns,
    fiscal_start_month):
  """Fail closed if existing dates carry stale or modified generated attributes.

  A calendar is intentionally small (one row per day). Checking stored values
  against the deterministic generator avoids a second persisted 'applied hash'
  that could diverge across independent promotion target environments.
  """
  statement = dialect.render_calendar_existing_rows(
    schema=schema, table=table, columns=columns,
  )
  rows = engine.fetch_all(statement)
  if rows is None:
    raise ValidationError('Calendar content cannot be inspected; do not reuse this load.')
  for values in rows:
    if len(values) != len(columns):
      raise ValidationError('Calendar column inspection returned an unexpected shape.')
    actual = dict(zip(columns, values))
    try:
      current_day = _coerce_date(actual['calendar_date'])
      expected = calendar_row(current_day, fiscal_start_month=fiscal_start_month)
    except (ValueError, TypeError, KeyError) as exc:
      raise ValidationError('Calendar contains an invalid Date; inspect or rebuild.') from exc
    for column in columns:
      if not _same_calendar_value(actual[column], expected[column]):
        raise ValidationError(
          f'Calendar {current_day.isoformat()}: generated attribute {column} '
          'does not match its definition. Review the configuration and '
          'perform an explicit Initialize/Rebuild before publication.'
        )


def _chunks(values, size):
  iterator = iter(values)
  while True:
    chunk = tuple(islice(iterator, size))
    if not chunk:
      return
    yield chunk


def _calendar_insert_statements(*, dialect, schema, table, columns, rows):
  """Yield rendered statements and row counts, splitting before execution.

  Enforce the dialect's optional UTF-8 SQL size budget on the complete SQL
  (including identifiers and literals), not on an estimated row width.
  """
  statement = dialect.render_calendar_insert_rows(
    schema=schema, table=table, columns=columns, rows=rows,
  )
  max_bytes = dialect.CALENDAR_INSERT_MAX_SQL_BYTES
  if max_bytes is None or len(statement.encode('utf-8')) <= max_bytes:
    yield statement, len(rows)
    return
  if len(rows) == 1:
    raise ValueError('A single Calendar insert row exceeds the dialect SQL size budget.')
  midpoint = len(rows) // 2
  for part in (rows[:midpoint], rows[midpoint:]):
    yield from _calendar_insert_statements(
      dialect=dialect, schema=schema, table=table, columns=columns, rows=part,
    )


def execute_calendar_dataset(*, definition, engine, dialect,
    initialize: bool = False, reference_year: int | None = None,
    batch_size: int | None = None) -> CalendarRuntimeResult:
  """Execute within the existing dataset load step using its dialect and engine.

  No SQLAlchemy side connection or separate calendar job is created.  The
  caller owns provisioning, run logging, retries, dependency order and outcome.
  """
  if batch_size is None:
    batch_size = dialect.CALENDAR_INSERT_BATCH_SIZE
  max_rows = dialect.CALENDAR_INSERT_MAX_ROWS
  if isinstance(batch_size, bool) or not isinstance(batch_size, int) or not 1 <= batch_size <= max_rows:
    raise ValueError(f'Calendar insert batch size must be between 1 and {max_rows}.')
  year = reference_year if reference_year is not None else date.today().year
  required, columns = prepare_calendar_runtime(definition=definition, reference_year=year)
  dataset = definition.generated_dataset
  schema, table = dataset.target_schema.schema_name, dataset.target_dataset_name
  # Initialize is also the documented repair operation for gaps, duplicates
  # or other invalid Calendar rows. It must not depend on a valid old range.
  minimum, maximum = (None, None) if initialize else _existing_bounds(
    engine=engine, dialect=dialect, schema=schema, table=table,
  )
  fiscal_month = definition.fiscal_start_month if definition.fiscal_enabled else None
  if minimum is not None:
    verify_calendar_content(
      engine=engine, dialect=dialect, schema=schema, table=table,
      columns=columns, fiscal_start_month=fiscal_month,
    )
  plan = plan_calendar_load(
    required=required, existing_min=minimum, existing_max=maximum,
    retention=definition.retention, initialize=initialize,
  )
  executed_sql_length = 0
  if plan.rebuild:
    # Explicit rebuild only. Ordinary load never truncates historical dates.
    statement = dialect.render_truncate_table(schema=schema, table=table)
    engine.execute(statement)
    executed_sql_length += len(statement)
  inserted = 0
  for span in plan.append:
    for chunk in _chunks(iter_calendar_rows(span, fiscal_start_month=fiscal_month), batch_size):
      for statement, row_count in _calendar_insert_statements(
          dialect=dialect, schema=schema, table=table, columns=columns, rows=chunk):
        engine.execute(statement)
        executed_sql_length += len(statement)
        inserted += row_count
  # Validate all generated attributes *before* optional retention pruning.
  # A bad insert must not be followed by a successful destructive prune.
  verify_calendar_content(
    engine=engine, dialect=dialect, schema=schema, table=table,
    columns=columns, fiscal_start_month=fiscal_month,
  )
  if plan.prune_to is not None:
    statement = dialect.render_calendar_prune(
      schema=schema, table=table, start=plan.prune_to.start,
      end=plan.prune_to.end,
    )
    engine.execute(statement)
    executed_sql_length += len(statement)
  # Verify after writing; a failed partial append never reports success.
  final_min, final_max = _existing_bounds(engine=engine, dialect=dialect, schema=schema, table=table)
  if final_min is None or final_min > required.start or final_max < required.end:
    raise ValidationError('Calendar load did not cover the required range; inspect and rebuild.')
  if plan.prune_to is not None and (final_min != required.start or final_max != required.end):
    raise ValidationError('Calendar pruning did not produce the configured range.')
  return CalendarRuntimeResult(
    rows_inserted=inserted, sql_length=executed_sql_length,
    operation=('rebuild' if initialize else ('initialize' if minimum is None else
      ('extend' if inserted or plan.prune_to is not None else 'unchanged'))),
    requested_start=required.start, requested_end=required.end,
  )
