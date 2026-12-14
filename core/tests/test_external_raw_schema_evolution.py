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

from dataclasses import replace
from io import StringIO
from types import SimpleNamespace

import pytest

from metadata.architecture.state import ArchitectureState, DatasetState, ColumnState
from metadata.architecture.migration_plan import MigrationAction, MigrationPlan
from metadata.architecture.physical_state import PhysicalArchitectureDiscoveryError, verify_external_raw_landing
from metadata.materialization.external_raw import evolve_external_raw_landing
from metadata.rendering.dialects.mssql import MssqlDialect
from metadata.rendering.dialects.fabric_warehouse import FabricWarehouseDialect


def _contract(name="name", length=110, nullable=False):
  return ColumnState(column_name=name, datatype="STRING", nullable=nullable,
                     active=True, max_length=length)


def _state(*columns):
  return ArchitectureState(datasets=(DatasetState(
    dataset_key="raw.customer", schema_short_name="raw", dataset_name="customer",
    materialization_type=None, incremental_strategy="full", historize=False,
    is_hist=False, active=True, column_states=columns,
  ),))


def _target(*columns):
  return SimpleNamespace(
    target_schema=SimpleNamespace(short_name="raw", schema_name="raw"),
    target_dataset_name="customer", effective_materialization_type="table",
    target_columns=[SimpleNamespace(target_column_name=c.column_name, datatype=c.datatype,
      max_length=c.max_length, decimal_precision=c.decimal_precision, decimal_scale=c.decimal_scale,
      nullable=c.nullable, active=True, ordinal_position=i) for i, c in enumerate(columns)],
  )


class _Catalog:
  def __init__(self, rows):
    self.rows = rows
    self.executed = []

  def fetch_all(self, sql):
    return self.rows

  def execute(self, sql):
    self.executed.append(sql)


def _action(name="name", action_type="ALTER_COLUMN"):
  return MigrationAction(action_type=action_type, strategy="ALTER_TABLE",
                         dataset_key="raw.customer", column_name=name)


def _evolve(catalog, before, after, actions, **kwargs):
  return evolve_external_raw_landing(target_dataset=_target(*after), dialect=MssqlDialect(),
    engine=catalog, dataset_key="raw.customer", recorded_state=_state(*before),
    current_state=_state(*after), migration_plan=MigrationPlan(tuple(actions)), **kwargs)


def _row(name="name", length=110, nullable="NO"):
  return (name, "nvarchar", length, None, None, nullable, "BASE TABLE")


@pytest.mark.parametrize("nullable", [False, True])
def test_widening_preserves_nullability(nullable):
  old = _contract(nullable=nullable)
  new = replace(old, max_length=120)
  catalog = _Catalog([_row(nullable="YES" if nullable else "NO")])
  assert _evolve(catalog, [old], [new], [_action()])
  assert len(catalog.executed) == 1
  sql = catalog.executed[0].upper()
  assert "ALTER COLUMN" in sql and "NVARCHAR(120)" in sql
  assert sql.endswith(" NULL" if nullable else " NOT NULL")
  assert ("NOT NULL" in sql) == (not nullable)


def test_already_applied_widening_needs_no_ddl():
  old = _contract()
  catalog = _Catalog([_row(length=120)])
  assert not _evolve(catalog, [old], [replace(old, max_length=120)], [_action()])
  assert not catalog.executed


@pytest.mark.parametrize("rows", [[_row(length=100)], [_row(nullable="YES")],
  [_row(), _row("other", 8)], []])
def test_unexpected_shape_blocks_all_ddl(rows):
  old = _contract()
  other = _contract("other", 10)
  catalog = _Catalog(rows)
  with pytest.raises(PhysicalArchitectureDiscoveryError):
    _evolve(catalog, [old, other], [replace(old, max_length=120), other], [_action()])
  assert not catalog.executed


@pytest.mark.parametrize("options", [{"no_type_changes": True}, {"fail_on_type_drift": True}])
def test_type_policy_prevents_widening(options):
  old = _contract()
  catalog = _Catalog([_row()])
  assert not _evolve(catalog, [old], [replace(old, max_length=120)], [_action()], **options)
  assert not catalog.executed


def test_narrowing_and_nullability_changes_are_not_automated():
  old = _contract()
  for new in (replace(old, max_length=90), replace(old, nullable=True, max_length=120)):
    catalog = _Catalog([_row()])
    assert not _evolve(catalog, [old], [new], [_action()])
    assert not catalog.executed


def test_nullable_addition_and_retry():
  old, added = _contract(), _contract("extra", 20, True)
  action = _action("extra", "ADD_COLUMN")
  catalog = _Catalog([_row()])
  assert _evolve(catalog, [old], [old, added], [action])
  assert len(catalog.executed) == 1 and catalog.executed[0].upper().endswith(" NULL")
  catalog = _Catalog([_row(), _row("extra", 20, "YES")])
  assert not _evolve(catalog, [old], [old, added], [action])
  assert not catalog.executed


def test_required_addition_is_not_automated():
  old, added = _contract(), _contract("extra", 20, False)
  catalog = _Catalog([_row()])
  assert not _evolve(catalog, [old], [old, added], [_action("extra", "ADD_COLUMN")])
  assert not catalog.executed


def test_decimal_widening_does_not_reduce_integer_capacity():
  old = replace(_contract(), datatype="DECIMAL", max_length=None, decimal_precision=12, decimal_scale=2)
  catalog = _Catalog([("name", "decimal", None, 12, 2, "NO", "BASE TABLE")])
  assert not _evolve(catalog, [old], [replace(old, decimal_precision=13, decimal_scale=4)], [_action()])
  assert not catalog.executed
  assert _evolve(catalog, [old], [replace(old, decimal_precision=14, decimal_scale=4)], [_action()])
  assert "DECIMAL(14,4)" in catalog.executed[0].upper().replace(" ", "")


def test_fabric_unsupported_alter_does_not_fall_back_to_rebuild():
  old = _contract()
  new = replace(old, max_length=120)
  catalog = _Catalog([("name", "varchar", 110, None, None, "NO", "BASE TABLE")])
  with pytest.raises(PhysicalArchitectureDiscoveryError, match="cannot apply the planned change in place"):
    evolve_external_raw_landing(target_dataset=_target(new), dialect=FabricWarehouseDialect(),
      engine=catalog, dataset_key="raw.customer", recorded_state=_state(old),
      current_state=_state(new), migration_plan=MigrationPlan((_action(),)))
  assert not catalog.executed


def test_multiple_changes_resume_after_partial_ddl():
  old, other = _contract(), _contract("other", 10, True)
  new, changed = replace(old, max_length=120), replace(other, max_length=20)
  catalog = _Catalog([_row(length=120), _row("other", 10, "YES")])
  assert _evolve(catalog, [old, other], [new, changed], [_action(), _action("other")])
  assert len(catalog.executed) == 1 and "NVARCHAR(20)" in catalog.executed[0].upper()


@pytest.mark.parametrize("mode", ["controlled", "unbound", "disabled", "postcheck_failure"])
def test_external_handoff_evolution_and_final_evidence(monkeypatch, mode):
  from django.core.management.base import CommandError
  from metadata.management.commands import elevata_load as load
  from metadata.architecture.applied_state import applied_dataset_keys

  old = _contract()
  new = replace(old, max_length=120)
  catalog = _Catalog([_row()])
  real_execute = catalog.execute

  def execute(sql):
    real_execute(sql)
    if mode != "postcheck_failure":
      catalog.rows = [_row(length=120)]

  catalog.execute = execute
  monkeypatch.setattr(load, "AUTO_PROVISION_TABLES", mode != "disabled")
  kwargs = dict(result={"dataset": "raw.customer", "status": "skipped", "kind": "ingestion",
    "status_reason": "external_ingest"}, target_dataset=_target(new), dialect=MssqlDialect(),
    engine=catalog, current_state=_state(new), recorded_state=_state(old), stdout=StringIO(),
    migration_plan=MigrationPlan((_action(),)), allow_schema_evolution=mode != "unbound")
  if mode == "controlled":
    result = load._apply_external_landing_evidence(**kwargs)
    assert result["status"] == "skipped" and result["external_contract_verified"] is True
    assert applied_dataset_keys([result]) == {"raw.customer"}
    assert len(catalog.executed) == 1
    assert "data population not verified" in kwargs["stdout"].getvalue()
  else:
    with pytest.raises(CommandError, match="External RAW contract not applied"):
      load._apply_external_landing_evidence(**kwargs)
    assert len(catalog.executed) == (1 if mode == "postcheck_failure" else 0)
    assert not applied_dataset_keys([kwargs["result"]])
