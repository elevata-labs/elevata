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

from types import SimpleNamespace

import pytest
from django.core.management.base import CommandError

from metadata.management.commands import elevata_load as load


def _target():
  return SimpleNamespace(
    target_schema=SimpleNamespace(schema_name="bizcore", short_name="bizcore"),
    target_dataset_name="bc_initial_incremental",
  )


def _migration(*, action_type="CREATE_DATASET", strategy="CREATE_TABLE", dataset_key="bizcore.bc_initial_incremental"):
  return SimpleNamespace(actions=[SimpleNamespace(
    action_type=action_type, strategy=strategy, dataset_key=dataset_key,
  )])


def _run(*, migration_plan=None, is_full_refresh=False):
  return load._ensure_new_target_before_schema_evolution(
    td=_target(), dataset_key="bizcore.bc_initial_incremental",
    migration_plan=_migration() if migration_plan is None else migration_plan,
    is_full_refresh=is_full_refresh, engine=object(), dialect=object(),
    schema_ensure_state=None, stdout=None, style=None,
    debug_materialization=False,
  )


def test_approved_initial_incremental_provisioned_before_column_evolution(monkeypatch):
  events = []
  exists_results = iter((False, True))
  monkeypatch.setattr(load, "AUTO_PROVISION_TABLES", True)
  monkeypatch.setattr(load, "_target_table_exists_for_ensure", lambda **kwargs: next(exists_results))
  monkeypatch.setattr(load, "_ensure_target_schema_for_batch", lambda **kwargs: events.append("schema"))
  monkeypatch.setattr(load, "ensure_target_table", lambda **kwargs: events.append("table"))
  assert _run() is True
  assert events == ["schema", "table"]


def test_existing_incremental_requires_no_reprovision(monkeypatch):
  monkeypatch.setattr(load, "_target_table_exists_for_ensure", lambda **kwargs: True)
  monkeypatch.setattr(load, "ensure_target_table", lambda **kwargs: pytest.fail("Unexpected CREATE TABLE"))
  assert _run() is False


@pytest.mark.parametrize("migration_plan,is_full_refresh", [
  (_migration(action_type="ADD_COLUMN"), False),
  (_migration(dataset_key="bizcore.another_table"), False),
  (_migration(strategy="CREATE_VIEW"), False),
  (_migration(), True),
  (SimpleNamespace(actions=[]), False),
])
def test_unauthorized_or_full_refresh_never_provisions(monkeypatch, migration_plan, is_full_refresh):
  monkeypatch.setattr(load, "_target_table_exists_for_ensure", lambda **kwargs: pytest.fail("Unexpected introspection"))
  monkeypatch.setattr(load, "ensure_target_table", lambda **kwargs: pytest.fail("Unexpected CREATE TABLE"))
  assert _run(migration_plan=migration_plan, is_full_refresh=is_full_refresh) is False


def test_unknown_physical_state_fails_closed(monkeypatch):
  monkeypatch.setattr(load, "_target_table_exists_for_ensure", lambda **kwargs: None)
  monkeypatch.setattr(load, "ensure_target_table", lambda **kwargs: pytest.fail("Unexpected CREATE TABLE"))
  with pytest.raises(CommandError, match="Cannot determine whether"):
    _run()


def test_disabled_provisioning_fails_closed(monkeypatch):
  monkeypatch.setattr(load, "AUTO_PROVISION_TABLES", False)
  monkeypatch.setattr(load, "_target_table_exists_for_ensure", lambda **kwargs: False)
  with pytest.raises(CommandError, match="AUTO_PROVISION_TABLES is disabled"):
    _run()


def test_initial_provisioning_must_be_observable(monkeypatch):
  monkeypatch.setattr(load, "AUTO_PROVISION_TABLES", True)
  monkeypatch.setattr(load, "_target_table_exists_for_ensure", lambda **kwargs: False)
  monkeypatch.setattr(load, "_ensure_target_schema_for_batch", lambda **kwargs: None)
  monkeypatch.setattr(load, "ensure_target_table", lambda **kwargs: None)
  with pytest.raises(CommandError, match="did not establish physical table"):
    _run()
