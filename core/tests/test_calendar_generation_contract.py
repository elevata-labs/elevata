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

import pytest

from metadata.services.calendar_generation import (
  CalendarRange, calendar_row, iter_calendar_rows, plan_calendar_load, required_range,
)


def test_rolling_range_is_independent_of_fact_dates():
  result = required_range(range_mode='rolling', reference_year=2026, past_years=10, future_years=3)
  assert result == CalendarRange(date(2016, 1, 1), date(2029, 12, 31))


def test_iso_week_crosses_gregorian_year_boundary():
  row = calendar_row(date(2021, 1, 1))
  assert row['calendar_date'] == date(2021, 1, 1)
  assert row['calendar_code'] == 20210101
  assert (row['iso_week_year'], row['iso_week'], row['iso_year_week']) == (2020, 53, '2020-W53')


def test_leap_day_and_weekend_are_deterministic():
  row = calendar_row(date(2024, 2, 29))
  assert (row['calendar_day'], row['calendar_month'], row['calendar_quarter'], row['calendar_year']) == (29, 2, 1, 2024)
  assert row['day_of_year'] == 60
  assert row['month_end'] == date(2024, 2, 29)
  assert row['weekend_flag'] is False
  assert len(list(iter_calendar_rows(CalendarRange(date(2024, 2, 28), date(2024, 3, 1))))) == 3


def test_fiscal_attributes_are_optional():
  assert 'fiscal_year' not in calendar_row(date(2026, 4, 1))
  april = calendar_row(date(2026, 4, 1), fiscal_start_month=4)
  march = calendar_row(date(2027, 3, 31), fiscal_start_month=4)
  assert (april['fiscal_year'], april['fiscal_month'], april['fiscal_quarter']) == (2027, 1, 1)
  assert (march['fiscal_year'], march['fiscal_month'], march['fiscal_quarter']) == (2027, 12, 4)


def test_normal_load_does_not_rebuild_or_prune_unless_requested():
  required = CalendarRange(date(2020, 1, 1), date(2030, 12, 31))
  plan = plan_calendar_load(
    required=required, existing_min=date(2019, 1, 1), existing_max=date(2029, 12, 31),
  )
  assert plan.append == (CalendarRange(date(2030, 1, 1), date(2030, 12, 31)),)
  assert plan.prune_to is None
  assert plan.rebuild is False
  prune = plan_calendar_load(
    required=required, existing_min=date(2019, 1, 1), existing_max=date(2029, 12, 31),
    retention='prune_to_range',
  )
  assert prune.prune_to == required
  rebuild = plan_calendar_load(required=required, existing_min=None, existing_max=None, initialize=True)
  assert rebuild.rebuild is True and rebuild.append == (required,)


def test_calendar_range_rejects_invalid_configurations():
  with pytest.raises(ValueError):
    required_range(range_mode='fixed', reference_year=2026, start_year=2028, end_year=2020)
  with pytest.raises(ValueError):
    required_range(range_mode='rolling', reference_year=2026, past_years=-1, future_years=2)
