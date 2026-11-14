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
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from metadata.architecture.execution_run_plan import (
  _calendar_execution_contract, build_execution_plan_fingerprint,
)
from metadata.management.commands.elevata_load import (
  _compute_execution_plan_fingerprint,
)
from metadata.models import CalendarDefinition, TargetDataset, TargetSchema


def test_calendar_execution_contract_detects_fiscal_config_change():
  dataset = TargetDataset(pk=88)
  definition = SimpleNamespace(
    logical_key=uuid4(), active=True, range_mode='rolling',
    past_years=10, future_years=3, start_year=None, end_year=None,
    retention='keep_history', fiscal_enabled=True, fiscal_start_month=4,
  )
  with patch.object(CalendarDefinition.objects, 'filter') as query:
    query.return_value.first.return_value = definition
    initial = _calendar_execution_contract(dataset)
    definition.fiscal_start_month = 7
    changed = _calendar_execution_contract(dataset)
  assert initial != changed


def test_run_plan_and_load_runner_share_same_fingerprint():
  dataset = TargetDataset(pk=88)
  dataset.target_schema = TargetSchema(short_name='bizcore')
  dataset.target_dataset_name = 'dim_calendar'
  dataset.incremental_strategy = 'full'
  dataset.materialization_type = 'table'
  dataset.updated_at = datetime(2026, 11, 13, tzinfo=timezone.utc)
  with patch.object(CalendarDefinition.objects, 'filter') as query:
    query.return_value.first.return_value = None
    expected = build_execution_plan_fingerprint((dataset,))
    actual = _compute_execution_plan_fingerprint((dataset,))
  assert actual == expected
