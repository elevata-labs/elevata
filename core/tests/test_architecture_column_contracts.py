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

from dataclasses import replace
import json

import pytest

from metadata.architecture.state import (
  ArchitectureState, DatasetState, ColumnState, COLUMN_CONTRACT_FIELDS, _stable_json_hash,
)
from metadata.architecture.diff import diff_architecture_states, column_reconciliation_reason
from metadata.architecture.store import ArchitectureStateStore
from metadata.architecture.report_builder import build_architecture_change_report
from metadata.materialization.policy import load_materialization_policy


def _dataset(*columns, schema="rawcore", name="customer", materialization="table"):
  return DatasetState(
    dataset_key=f"{schema}.{name}", schema_short_name=schema, dataset_name=name,
    materialization_type=materialization, incremental_strategy="full",
    historize=False, is_hist=False, active=True, column_states=tuple(columns),
  )


def _col(**kwargs):
  return replace(ColumnState("id", "STRING", False, True), **kwargs)


def _state(*datasets):
  return ArchitectureState(datasets=tuple(datasets))


def _report(previous, current, scope=None):
  return build_architecture_change_report(
    previous_state=previous, current_state=current, policy=load_materialization_policy(),
    relevant_dataset_keys=scope,
  )


@pytest.mark.parametrize("field,before,after", [
  ("max_length", 10, 40),
  ("decimal_precision", 12, 18),
  ("decimal_scale", 2, 4),
  ("surrogate_expression", "HASH256(old)", "HASH256(new)"),
])
def test_extended_contract_fields_participate_in_fingerprint_and_diff(field, before, after):
  old = _state(_dataset(_col(**{field: before})))
  new = _state(_dataset(_col(**{field: after})))
  assert old.fingerprint != new.fingerprint
  assert ArchitectureStateStore.deserialize(ArchitectureStateStore.serialize(new)) == new
  change, = diff_architecture_states(old, new).column_changes
  assert change.details["changed_fields"] == [field]
  assert change.details["previous"][field] == before
  assert change.details["current"][field] == after
  report = _report(old, new)
  if field == "surrogate_expression":
    assert report.is_blocked
    assert [a.action_type for a in report.migration_actions] == ["RECONCILE_COLUMN"]
  else:
    assert not report.is_blocked
    assert [a.action_type for a in report.migration_actions] == ["ALTER_COLUMN"]


def test_legacy_missing_values_are_distinct_from_explicit_null_and_preserved():
  current = _state(_dataset(_col()))
  legacy = ArchitectureStateStore.serialize(current)
  column = legacy["datasets"][0]["columns"][0]
  for field in COLUMN_CONTRACT_FIELDS:
    column.pop(field)
  before = ArchitectureStateStore.deserialize(legacy)
  assert ArchitectureStateStore.serialize(before) == legacy
  assert before.datasets[0].column_states[0].unknown_contract_fields == COLUMN_CONTRACT_FIELDS
  assert before.fingerprint != current.fingerprint
  change, = diff_architecture_states(before, current).column_changes
  assert set(change.details["changed_fields"]) == set(COLUMN_CONTRACT_FIELDS)
  assert set(change.details["unknown_previous_fields"]) == set(COLUMN_CONTRACT_FIELDS)
  for field in COLUMN_CONTRACT_FIELDS:
    assert field not in change.details["previous"]
    assert change.details["current"][field] is None
  assert column_reconciliation_reason(change)
  assert _report(before, current).is_blocked


def test_legacy_fingerprint_is_preserved_and_roundtrip_does_not_invent_values():
  current = _state(_dataset(_col(max_length=20)))
  old = _state(_dataset(_col(unknown_contract_fields=COLUMN_CONTRACT_FIELDS)))
  legacy_payload = old.datasets[0].fingerprint_payload()
  assert old.fingerprint == _stable_json_hash([legacy_payload])
  serialized = ArchitectureStateStore.serialize(old)
  assert all(f not in serialized["datasets"][0]["columns"][0] for f in COLUMN_CONTRACT_FIELDS)
  restored = ArchitectureStateStore.deserialize(json.loads(json.dumps(serialized)))
  assert restored == old
  assert restored.fingerprint != current.fingerprint


def test_mixed_baseline_only_blocks_unverified_scope_and_first_deployment_remains_allowed():
  old_a = _dataset(_col(unknown_contract_fields=COLUMN_CONTRACT_FIELDS), schema="raw", name="a")
  a = _dataset(_col(max_length=10), schema="raw", name="a")
  b = _dataset(_col(max_length=20), schema="raw", name="b")
  previous = _state(old_a)
  current = _state(a, b)
  assert _report(previous, current, {"raw.a"}).is_blocked
  assert not _report(previous, current, {"raw.b"}).is_blocked
  assert not _report(None, current).is_blocked
  assert not _report(_state(a), current, {"raw.a"}).has_changes


@pytest.mark.parametrize("materialization", ["table", "view"])
def test_existing_identity_expression_requires_reconciliation_even_for_views(materialization):
  old = _state(_dataset(_col(system_role="surrogate_key", surrogate_expression="old"), materialization=materialization))
  new = _state(_dataset(_col(system_role="surrogate_key", surrogate_expression="new"), materialization=materialization))
  report = _report(old, new)
  assert report.is_blocked
  assert [a.action_type for a in report.migration_actions] == ["RECONCILE_COLUMN"]
  assert report.policy_decisions[0].code == "COLUMN_RECONCILIATION_REQUIRED"
  assert "elevata_state --reconcile-dataset rawcore.customer" in report.policy_decisions[0].message


@pytest.mark.parametrize("schema", ["raw", "stage", "rawcore", "bizcore"])
def test_business_key_role_evolution_is_layer_aware(schema):
  old = _state(_dataset(_col(), schema=schema))
  new = _state(_dataset(_col(system_role="business_key"), schema=schema))
  report = _report(old, new)
  if schema in {"raw", "stage"}:
    assert not report.is_blocked
    assert [a.action_type for a in report.migration_actions] == ["UPDATE_COLUMN_CONTRACT"]
  else:
    assert report.is_blocked
    assert [a.action_type for a in report.migration_actions] == ["RECONCILE_COLUMN"]


@pytest.mark.parametrize("change", ["add", "remove", "retire"])
def test_identity_column_lifecycle_on_existing_dataset_requires_reconciliation(change):
  identity = _col(system_role="business_key")
  regular = replace(_col(), column_name="name")
  old_cols, new_cols = (regular, identity), (regular,)
  if change == "add":
    old_cols, new_cols = new_cols, old_cols
  elif change == "retire":
    new_cols = (regular, replace(identity, active=False))
  report = _report(_state(_dataset(*old_cols)), _state(_dataset(*new_cols)))
  assert report.is_blocked
  assert any(a.action_type == "RECONCILE_COLUMN" for a in report.migration_actions)


def test_scoped_reconciliation_preserves_other_unknown_contracts_and_audits(tmp_path, monkeypatch):
  from metadata.architecture import reconciliation as rec
  from metadata.architecture.paths import ArchitectureArtifactContext
  a, b = (_dataset(_col(max_length=20), schema="raw", name=name) for name in ("a", "b"))
  current = _state(a, b)
  payload = ArchitectureStateStore.serialize(current)
  for row in payload["datasets"]:
    for key in COLUMN_CONTRACT_FIELDS:
      row["columns"][0].pop(key)
  previous = ArchitectureStateStore.deserialize(payload)
  store = ArchitectureStateStore(tmp_path)
  store.save(previous)
  monkeypatch.setattr(rec.ArchitectureStateService, "build_current_state", lambda self: current)
  review = rec.reconciliation_payload(context=ArchitectureArtifactContext("dev", "tstdwh"),
    previous=previous, current=current, scope=("raw.a",), verified_metadata_fingerprint="evidence")
  receipt = rec.commit_reconciliation(store=store, previous=previous, current=current,
    scope=("raw.a",), review=review, reason="Verified existing applied metadata and data")
  assert receipt.is_file()
  applied = store.load()
  assert applied.datasets_by_key["raw.a"] == a
  assert applied.datasets_by_key["raw.b"] == previous.datasets_by_key["raw.b"]
  assert not _report(applied, current, {"raw.a"}).has_changes
  assert _report(applied, current, {"raw.b"}).is_blocked
