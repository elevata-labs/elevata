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
from datetime import date, timedelta
from calendar import monthrange, day_name as english_day_names, month_name as english_month_names


@dataclass(frozen=True)
class CalendarRange:
  start: date
  end: date


@dataclass(frozen=True)
class CalendarLoadPlan:
  """Calendar row ranges to append, and optional range eligible for pruning.

  Pure data contract. Physical execution is delegated to the canonical runtime/dialect.
  """
  append: tuple[CalendarRange, ...]
  prune_to: CalendarRange | None
  rebuild: bool


def required_range(*, range_mode: str, reference_year: int,
    past_years: int | None = None, future_years: int | None = None,
    start_year: int | None = None, end_year: int | None = None) -> CalendarRange:
  if range_mode == 'rolling':
    if past_years is None or future_years is None or past_years < 0 or future_years < 0:
      raise ValueError('Rolling Calendar requires non-negative past and future years.')
    first, last = reference_year - past_years, reference_year + future_years
  elif range_mode == 'fixed':
    if start_year is None or end_year is None or start_year > end_year:
      raise ValueError('Fixed Calendar requires an ordered start and end year.')
    first, last = start_year, end_year
  else:
    raise ValueError('Unsupported Calendar range mode.')
  if first < 1 or last > 9999:
    raise ValueError('Calendar years must remain within the supported date range.')
  return CalendarRange(date(first, 1, 1), date(last, 12, 31))


def plan_calendar_load(*, required: CalendarRange,
    existing_min: date | None, existing_max: date | None,
    retention: str = 'keep_history', initialize: bool = False) -> CalendarLoadPlan:
  if retention not in {'keep_history', 'prune_to_range'}:
    raise ValueError('Choose KEEP_HISTORY or PRUNE_TO_RANGE.')
  if (existing_min is None) != (existing_max is None):
    raise ValueError('Existing Calendar range is incomplete; inspect before loading.')
  if existing_min is not None and existing_min > existing_max:
    raise ValueError('Existing Calendar bounds are inconsistent.')
  if initialize or existing_min is None:
    return CalendarLoadPlan((required,), None, initialize)
  # We only append contiguous missing dates. Interior gaps require Initialize/Rebuild;
  # the execution adapter must verify completeness before applying the plan.
  additions = []
  if required.start < existing_min:
    additions.append(CalendarRange(required.start, existing_min - timedelta(days=1)))
  if required.end > existing_max:
    additions.append(CalendarRange(existing_max + timedelta(days=1), required.end))
  return CalendarLoadPlan(
    tuple(additions), required if retention == 'prune_to_range' else None, False,
  )


def _month_end(year: int, month: int) -> date:
  return date(year, month, monthrange(year, month)[1])


def _fiscal_fields(day: date, start_month: int) -> dict:
  shifted = (day.month - start_month) % 12
  fiscal_month = shifted + 1
  fiscal_quarter = (shifted // 3) + 1
  # Fiscal year denotes the calendar year in which the fiscal period ends.
  fiscal_year = day.year if start_month == 1 or day.month < start_month else day.year + 1
  return {
    'fiscal_month': fiscal_month,
    'fiscal_quarter': fiscal_quarter,
    'fiscal_year': fiscal_year,
    'fiscal_year_month': f'{fiscal_year:04d}-{fiscal_month:02d}',
    'fiscal_year_quarter': f'{fiscal_year:04d}-Q{fiscal_quarter}',
  }


def calendar_row(day: date, *, fiscal_start_month: int | None = None) -> dict:
  """Stable source-neutral values; no SQL, environment clock or regional holidays."""
  if fiscal_start_month is not None and not 1 <= fiscal_start_month <= 12:
    raise ValueError('Fiscal start month must be in 1..12.')
  iso_year, iso_week, iso_weekday = day.isocalendar()
  quarter = (day.month - 1) // 3 + 1
  quarter_first = 3 * (quarter - 1) + 1
  quarter_last = quarter_first + 2
  values = {
    'calendar_date': day,
    'calendar_code': day.year * 10000 + day.month * 100 + day.day,
    'calendar_day': day.day,
    'day_of_week': iso_weekday,
    'day_name': english_day_names[day.weekday()],
    'day_of_year': day.timetuple().tm_yday,
    'calendar_month': day.month,
    'month_number': day.month,
    'month_name': english_month_names[day.month],
    'calendar_quarter': quarter,
    'calendar_year': day.year,
    'year_month': f'{day.year:04d}-{day.month:02d}',
    'year_quarter': f'{day.year:04d}-Q{quarter}',
    'weekend_flag': iso_weekday >= 6,
    'month_start': date(day.year, day.month, 1),
    'month_end': _month_end(day.year, day.month),
    'quarter_start': date(day.year, quarter_first, 1),
    'quarter_end': _month_end(day.year, quarter_last),
    'year_start': date(day.year, 1, 1),
    'year_end': date(day.year, 12, 31),
    'iso_week': iso_week,
    'iso_week_year': iso_year,
    'iso_year_week': f'{iso_year:04d}-W{iso_week:02d}',
  }
  if fiscal_start_month is not None:
    values.update(_fiscal_fields(day, fiscal_start_month))
  return values


def iter_calendar_rows(span: CalendarRange, *, fiscal_start_month: int | None = None):
  if span.start > span.end:
    raise ValueError('Calendar start must not exceed its end.')
  ordinal = span.start.toordinal()
  end = span.end.toordinal()
  while ordinal <= end:
    yield calendar_row(date.fromordinal(ordinal), fiscal_start_month=fiscal_start_month)
    ordinal += 1
