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

import pytest
from django.core.management.base import CommandError

from metadata.architecture.execution_run_outcome import (
  write_execution_run_plan_step_outcome,
)
from metadata.architecture.execution_run_plan import (
  ExecutionRunPlan,
  ExecutionRunPlanStore,
)
from metadata.architecture.execution_run_plan_state import (
  save_execution_run_plan_bundle,
  ExecutionRunPlanAppliedBinding,
  require_execution_run_plan_applied_binding,
  validate_scheduler_recorded_baseline,
)
from metadata.architecture.state import (
  ArchitectureState,
  ColumnState,
  DatasetState,
)
from metadata.architecture.store import ArchitectureStateStore, ArchitectureStateConflict
from metadata.architecture.applied_state import AppliedRetirementSelection
from metadata.management.commands import elevata_finalize_run_plan


def _state(nullable: bool = False) -> ArchitectureState:
  """
  Return one architecture state used by finalization tests.
  """
  return ArchitectureState(datasets=(
    DatasetState(
      dataset_key="rawcore.customer",
      schema_short_name="rawcore",
      dataset_name="customer",
      materialization_type=None,
      incremental_strategy="merge",
      historize=True,
      is_hist=False,
      active=True,
      column_states=(
        ColumnState(
          column_name="customer_id",
          datatype="INT",
          nullable=nullable,
          active=True,
        ),
      ),
    ),
  ))


def _plan(state: ArchitectureState) -> ExecutionRunPlan:
  """
  Return one finalizable run plan.
  """
  return ExecutionRunPlan(
    run_plan_id="run-plan-001",
    batch_run_id="batch-001",
    created_at="2026-07-27T04:00:00Z",
    profile_name="dev",
    target_system_short="msdwh",
    scope_mode="all",
    scope_key="all",
    scope_label="All datasets",
    dependency_mode="with_dependencies",
    review_status="initial_deployment",
    approval_id=None,
    architecture_fingerprint=state.fingerprint,
    report_fingerprint="b" * 64,
    impact_plan_fingerprint="c" * 64,
    preview_fingerprint="d" * 64,
    execution_plan_fingerprint="e" * 64,
    root_dataset_keys=("rawcore.customer",),
    dataset_decisions=(("rawcore.customer", "FULL_REBUILD"),),
    applied_state_binding=ExecutionRunPlanAppliedBinding(
      None, True, state.semantic_fingerprint,
    ).serialize(),
  )


def test_finalizer_persists_planned_state_and_reports_later_drift(
  monkeypatch,
  tmp_path,
) -> None:
  """
  Verify metadata drift no longer invalidates an otherwise successful run.
  """
  planned = _state()
  current = _state(nullable=True)
  plan = _plan(planned)
  run_plan_path, _planned_state_path = save_execution_run_plan_bundle(
    store=ExecutionRunPlanStore(base_path=tmp_path),
    plan=plan,
    planned_state=planned,
  )
  write_execution_run_plan_step_outcome(
    run_plan_path=run_plan_path,
    plan=plan,
    dataset_key="rawcore.customer",
    result={
      "dataset": "rawcore.customer",
      "status": "success",
      "kind": "sql",
      "load_run_id": "load-001",
      "attempt_no": 1,
    },
    had_error=False,
    recorded_at="2026-07-27T04:05:00Z",
  )

  state_dir = tmp_path / "applied-state"

  class TestArchitectureStateStore(ArchitectureStateStore):
    """
    Store applied state in the isolated test directory.
    """

    def __init__(self, *args, **kwargs):
      super().__init__(base_path=state_dir)

  monkeypatch.setattr(
    elevata_finalize_run_plan,
    "ArchitectureStateStore",
    TestArchitectureStateStore,
  )
  monkeypatch.setattr(
    elevata_finalize_run_plan.ArchitectureStateService,
    "build_current_state",
    lambda self: current,
  )

  (
    finalized_plan,
    outcomes,
    state_path,
    finalization_path,
    finalization,
    drift,
  ) = elevata_finalize_run_plan.finalize_execution_run_plan(
    run_plan_path=run_plan_path,
  )

  assert finalized_plan == plan
  assert len(outcomes) == 1
  assert finalization_path.exists()
  assert finalization["architecture_fingerprint"] == planned.fingerprint
  assert ArchitectureStateStore.load_file(state_path) == planned
  assert drift.status == "changed"
  assert drift.current_fingerprint == current.fingerprint
  assert drift.column_changes == (
    "COLUMN_CHANGED rawcore.customer.customer_id fields=nullable",
  )

  ArchitectureStateStore.save_file(
    state_path,
    current,
  )
  (
    _second_plan,
    _second_outcomes,
    second_state_path,
    _second_finalization_path,
    _second_finalization,
    _second_drift,
  ) = elevata_finalize_run_plan.finalize_execution_run_plan(
    run_plan_path=run_plan_path,
  )

  assert second_state_path == state_path
  assert ArchitectureStateStore.load_file(state_path) == current


@pytest.fixture
def scheduler_store(monkeypatch, tmp_path):
  store = ArchitectureStateStore(base_path=tmp_path / "applied")
  monkeypatch.setattr(elevata_finalize_run_plan, "ArchitectureStateStore", lambda **kwargs: store)
  return store


def _dataset(key, *, nullable=False):
  original = _state(nullable).datasets[0]
  schema, name = key.split(".")
  return replace(original, dataset_key=key, schema_short_name=schema,
                 dataset_name=name, historize=False)


def _bound_plan(planned, expected, key, *, retirement=None, initial=False):
  plan = replace(
    _plan(planned), scope_mode="target_dataset", scope_key=key,
    root_dataset_keys=(key,), dataset_decisions=((key, "FULL_REBUILD"),),
    review_status="approved" if retirement else "no_changes",
    approval_id="approved-retirement" if retirement else None,
    applied_state_binding=ExecutionRunPlanAppliedBinding(
      expected, initial, planned.semantic_fingerprint, retirement,
    ).serialize(),
  )
  return plan


def _result(key, **overrides):
  return {"outcome": {"dataset": key, "status": "success", "kind": "sql", **overrides}}


def _commit(plan, planned, *outcomes):
  return elevata_finalize_run_plan._persist_planned_architecture_state(
    plan=plan, planned_state=planned, outcomes=outcomes,
  )


def test_scoped_scheduler_finalization_merges_disjoint_updates(scheduler_store):
  a, b = _dataset("stage.a"), _dataset("stage.b")
  expected = ArchitectureState()
  planned = ArchitectureState(datasets=(a, b))
  scheduler_store.save(expected)
  plan_a = _bound_plan(planned, expected, a.dataset_key)
  plan_b = _bound_plan(planned, expected, b.dataset_key)
  _commit(plan_a, planned, _result(a.dataset_key))
  assert scheduler_store.load().datasets == (a,)
  _commit(plan_b, planned, _result(b.dataset_key))
  assert scheduler_store.load() == planned


def test_scheduler_finalization_rejects_changed_relevant_baseline(scheduler_store):
  a = _dataset("stage.a")
  changed = _dataset("stage.a", nullable=True)
  expected = ArchitectureState(datasets=(a,))
  planned = ArchitectureState(datasets=(a, _dataset("stage.b")))
  latest = ArchitectureState(datasets=(changed,))
  scheduler_store.save(latest)
  plan = _bound_plan(planned, expected, a.dataset_key)
  with pytest.raises(CommandError, match="changed during execution"):
    _commit(plan, planned, _result(a.dataset_key))
  assert scheduler_store.load() == latest
  binding = require_execution_run_plan_applied_binding(plan=plan, planned_state=planned)
  with pytest.raises(ArchitectureStateConflict, match="Relevant recorded"):
    validate_scheduler_recorded_baseline(plan=plan, planned_state=planned,
                                        binding=binding, recorded_state=latest)


@pytest.mark.parametrize("verified", [False, True])
def test_scheduler_external_raw_requires_new_landing_evidence(scheduler_store, verified):
  raw = _dataset("raw.customer")
  planned = ArchitectureState(datasets=(raw, _dataset("stage.customer")))
  plan = _bound_plan(planned, None, raw.dataset_key, initial=True)
  outcome = _result(raw.dataset_key, status="skipped", kind="ingestion",
                    status_reason="external_ingest", external_contract_verified=verified)
  if verified:
    _commit(plan, planned, outcome)
    assert scheduler_store.load().datasets == (raw,)
  else:
    with pytest.raises(CommandError, match="lacks applied contract evidence"):
      _commit(plan, planned, outcome)
    assert scheduler_store.load() is None


def test_scheduler_unchanged_external_raw_does_not_rewrite_baseline(scheduler_store):
  raw = _dataset("raw.customer")
  expected = ArchitectureState(datasets=(raw,))
  planned = ArchitectureState(datasets=(raw, _dataset("stage.customer")))
  scheduler_store.save(expected)
  before = scheduler_store.state_file_path().stat().st_mtime_ns
  plan = _bound_plan(planned, expected, raw.dataset_key)
  _commit(plan, planned, _result(raw.dataset_key, status="skipped", kind="ingestion",
                                status_reason="external_ingest"))
  assert scheduler_store.load() == expected
  assert scheduler_store.state_file_path().stat().st_mtime_ns == before


def test_scheduler_reuse_applies_only_planned_dataset(scheduler_store):
  a, b = _dataset("serving.a"), _dataset("serving.b")
  expected = ArchitectureState(datasets=(a,))
  planned = ArchitectureState(datasets=(a, b))
  scheduler_store.save(expected)
  plan = replace(_bound_plan(planned, expected, a.dataset_key),
                 dataset_decisions=((a.dataset_key, "REUSE"),))
  _commit(plan, planned, _result(a.dataset_key, status="skipped", kind="impact_reuse",
                              status_reason="execution_impact_reuse"))
  assert scheduler_store.load() == expected


def test_scheduler_finalizer_retry_after_commit_is_idempotent(scheduler_store):
  a = _dataset("stage.a")
  planned = ArchitectureState(datasets=(a,))
  plan = _bound_plan(planned, None, a.dataset_key, initial=True)
  _commit(plan, planned, _result(a.dataset_key))
  before = scheduler_store.state_file_path().stat().st_mtime_ns
  _commit(plan, planned, _result(a.dataset_key))
  assert scheduler_store.load() == planned
  assert scheduler_store.state_file_path().stat().st_mtime_ns == before


def test_scheduler_finalization_applies_only_approved_retirement(scheduler_store):
  a, retired, other = _dataset("stage.a"), _dataset("stage.retired"), _dataset("stage.other")
  expected = ArchitectureState(datasets=(a, retired, other))
  planned = ArchitectureState(datasets=(a,))
  scheduler_store.save(expected)
  retirement = AppliedRetirementSelection(
    (retired.dataset_key,), expected.fingerprint, expected.semantic_fingerprint,
    planned.fingerprint, planned.semantic_fingerprint,
  )
  plan = replace(_bound_plan(planned, expected, a.dataset_key, retirement=retirement),
                 scope_mode="schema", scope_key="stage")
  _commit(plan, planned, _result(a.dataset_key))
  assert scheduler_store.load().datasets == (a, other)


def test_legacy_plan_cannot_overwrite_baseline(scheduler_store):
  planned = _state()
  expected = _state(nullable=True)
  scheduler_store.save(expected)
  plan = replace(_plan(planned), applied_state_binding=None)
  with pytest.raises(CommandError, match="predates applied-state binding"):
    _commit(plan, planned, _result("rawcore.customer"))
  assert scheduler_store.load() == expected


def test_finalized_plan_does_not_restore_lost_baseline(scheduler_store):
  planned = _state()
  with pytest.raises(CommandError, match="no readable recorded Architecture State"):
    elevata_finalize_run_plan._resolve_existing_finalized_state_path(
      plan=_plan(planned), planned_state=planned,
    )
  assert scheduler_store.load() is None


def test_planned_semantic_state_is_bound_to_run_plan():
  planned = _state()
  altered = replace(planned, semantic_contract=({"kind": "grain", "dataset": "rawcore.customer"},))
  assert altered.fingerprint == planned.fingerprint
  with pytest.raises(ValueError, match="Planned semantic Architecture State differs"):
    require_execution_run_plan_applied_binding(plan=_plan(planned), planned_state=altered)
