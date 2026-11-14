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

from metadata.architecture.approval import (
  build_architecture_approval_artifact, check_architecture_approval,
)
from metadata.architecture.report_builder import build_architecture_change_report
from metadata.architecture.state import ArchitectureState
from metadata.architecture.store import ArchitectureStateStore
from metadata.materialization.policy import MaterializationPolicy


def _state(name):
  return ArchitectureState(semantic_contract=({
    "kind": "model", "key": "model-one", "fact_dataset": "serving.sales",
    "domain": None, "name": "Sales", "relationships": [],
    "metrics": [{"key": "metric-one", "name": name}],
  },))


def _report(previous, current, scope=None):
  return build_architecture_change_report(
    previous_state=previous, current_state=current,
    policy=MaterializationPolicy(
      sync_schema_shorts={"rawcore", "bizcore"},
      allow_auto_drop_columns=False,
      allow_type_alter=False,
    ),
    relevant_dataset_keys=scope,
  )


def test_semantic_change_invalidates_approval_without_physical_migration():
  previous, current = _state("Net Revenue"), _state("Net Sales Revenue")
  assert previous.fingerprint == current.fingerprint
  report = _report(previous, current)
  assert report.has_changes and report.semantic_has_changes
  assert report.migration_actions == ()
  assert report.current_semantic_fingerprint != report.previous_semantic_fingerprint
  old = _report(previous, previous)
  artifact = build_architecture_approval_artifact(
    report_payload=old.to_dict(), decided_by="Reviewer",
    decided_at="2026-11-13T00:00:00+00:00",
  )
  assert not check_architecture_approval(
    report_payload=report.to_dict(), approval_payload=artifact.to_dict(),
  ).is_valid


def test_unrelated_scope_does_not_include_semantic_metric_change():
  report = _report(_state("Net Revenue"), _state("Changed"), {"serving.other"})
  assert not report.has_changes
  assert not report.semantic_has_changes


def test_semantic_state_roundtrip_and_legacy_payload():
  state = _state("Net Revenue")
  assert ArchitectureStateStore.deserialize(ArchitectureStateStore.serialize(state)) == state
  assert list(ArchitectureStateStore.serialize(ArchitectureState())) == ["datasets"]
  assert ArchitectureStateStore.deserialize({"datasets": []}) == ArchitectureState()


def test_semantic_payload_is_stable_across_ordering():
  state = _state("Net Revenue")
  assert state.semantic_fingerprint == replace(state).semantic_fingerprint
