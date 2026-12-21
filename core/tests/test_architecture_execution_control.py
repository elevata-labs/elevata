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

from metadata.architecture.control import ArchitectureControlScope
from metadata.architecture.execution_impact import ExecutionImpactSelection
from metadata.architecture.execution_preview import (
  ArchitectureExecutionImpactBinding,
)
from metadata.architecture import execution_control


class FakeExecutionRecordStore:
  """
  Execution record store test double.
  """

  def __init__(self):
    self.saved_record = None

  def save(self, record):
    """
    Capture the stored execution record.
    """
    self.saved_record = record
    return f".elevata/executions/{record.execution_id}.execution.json"


def _preview(
  *,
  can_execute: bool = True,
  dependency_mode: str = "with_dependencies",
  impact_plan_binding=None,
  root_dataset_keys: tuple[str, ...] = ("raw.customer",),
  execution_dataset_keys: tuple[str, ...] = ("raw.customer",),
) -> SimpleNamespace:
  """
  Return an execution-preview-shaped object.
  """
  return SimpleNamespace(
    scope_key="all",
    scope_label="All datasets",
    dependency_mode=dependency_mode,
    root_dataset_keys=root_dataset_keys,
    execution_dataset_keys=execution_dataset_keys,
    report_fingerprint="report-1",
    approval_id="apr_123",
    preview_fingerprint="preview-1",
    impact_plan_binding=impact_plan_binding,
    gate=SimpleNamespace(
      can_execute=can_execute,
      message="Execution requires a matching approval artifact.",
    ),
  )


def _patch_control_dependencies(
  monkeypatch,
  *,
  can_execute: bool = True,
) -> None:
  """
  Patch Architecture Control context and preview dependencies.
  """
  monkeypatch.setattr(
    execution_control,
    "build_architecture_control_context",
    lambda scope, **kwargs: SimpleNamespace(),
  )
  monkeypatch.setattr(
    execution_control,
    "resolve_architecture_execution_scope",
    lambda scope, *, no_deps=False: SimpleNamespace(
      roots=(),
      execution_order=(),
      root_dataset_keys=("raw.customer",),
      execution_dataset_keys=("raw.customer",),
      dependency_mode=(
        "target_only" if no_deps else "with_dependencies"
      ),
    ),
  )
  monkeypatch.setattr(
    execution_control,
    "build_architecture_execution_preview",
    lambda scope, *,
    control_context=None,
    no_deps=False,
    execution_scope_resolution=None: _preview(
      can_execute=can_execute,
      dependency_mode="target_only" if no_deps else "with_dependencies",
    ),
  )


def test_execute_architecture_control_scope_runs_all_scope(
  monkeypatch,
) -> None:
  """
  Verify controlled execution command construction for all datasets.
  """
  _patch_control_dependencies(monkeypatch)

  calls = {}

  def fake_command_runner(command_name, *args, **options):
    """
    Capture command invocation and write command output.
    """
    calls["command_name"] = command_name
    calls["args"] = args
    calls["options"] = options
    options["stdout"].write("done\n")

  result = execution_control.execute_architecture_control_scope(
    ArchitectureControlScope.for_all(),
    actor="Ilona",
    command_runner=fake_command_runner,
    record_store=FakeExecutionRecordStore(),
  )

  assert result.succeeded is True
  assert result.message == "Architecture execution completed for All datasets by Ilona."
  assert calls["command_name"] == "elevata_load"
  assert calls["args"] == ()
  assert calls["options"]["all_datasets"] is True
  assert calls["options"]["execute"] is True
  assert calls["options"]["no_print"] is False
  assert result.output_lines == ("done",)
  assert result.output_tail == ("done",)
  assert result.output_truncated is False
  assert result.scope_mode == "all"
  assert result.root_dataset_keys == ("raw.customer",)
  assert result.execution_dataset_keys == ("raw.customer",)
  assert result.execution_id
  assert result.execution_record_path.endswith(".execution.json")
  assert result.execution_record_fingerprint


def test_execute_architecture_control_scope_runs_schema_scope(
  monkeypatch,
) -> None:
  """
  Verify controlled execution command construction for a schema scope.
  """
  _patch_control_dependencies(monkeypatch)

  calls = {}

  def fake_command_runner(command_name, *args, **options):
    """
    Capture command invocation.
    """
    calls["command_name"] = command_name
    calls["args"] = args
    calls["options"] = options

  result = execution_control.execute_architecture_control_scope(
    ArchitectureControlScope.for_schema("serving"),
    command_runner=fake_command_runner,
    record_store=FakeExecutionRecordStore(),
  )

  assert result.succeeded is True
  assert calls["command_name"] == "elevata_load"
  assert calls["args"] == ()
  assert calls["options"]["all_datasets"] is True
  assert calls["options"]["schema_short"] == "serving"
  assert calls["options"]["execute"] is True
  assert calls["options"]["no_print"] is False
  assert calls["options"]["no_deps"] is False


def test_execute_architecture_control_scope_runs_target_dataset_scope(
  monkeypatch,
) -> None:
  """
  Verify controlled execution command construction for a TargetDataset scope.
  """
  _patch_control_dependencies(monkeypatch)

  calls = {}

  def fake_command_runner(command_name, *args, **options):
    """
    Capture command invocation.
    """
    calls["command_name"] = command_name
    calls["args"] = args
    calls["options"] = options

  scope = ArchitectureControlScope(
    mode="target_dataset",
    schema_short="serving",
    target_name="Customer",
    dataset_key="serving.Customer",
  )

  result = execution_control.execute_architecture_control_scope(
    scope,
    command_runner=fake_command_runner,
    record_store=FakeExecutionRecordStore(),
  )

  assert result.succeeded is True
  assert calls["command_name"] == "elevata_load"
  assert calls["args"] == ("Customer",)
  assert calls["options"]["schema_short"] == "serving"
  assert calls["options"]["execute"] is True
  assert calls["options"]["no_print"] is False
  assert calls["options"]["no_deps"] is False


def test_execute_architecture_control_scope_blocks_when_gate_is_closed(
  monkeypatch,
) -> None:
  """
  Verify controlled execution refuses closed execution gates.
  """
  _patch_control_dependencies(monkeypatch, can_execute=False)

  with pytest.raises(
    execution_control.ArchitectureControlledExecutionError,
    match="Execution requires a matching approval artifact.",
  ):
    execution_control.execute_architecture_control_scope(
      ArchitectureControlScope.for_all(),
      record_store=FakeExecutionRecordStore(),
    )


def test_execute_architecture_control_scope_returns_failed_result_on_command_error(
  monkeypatch,
) -> None:
  """
  Verify command errors are returned as failed execution results.
  """
  _patch_control_dependencies(monkeypatch)

  def fake_command_runner(command_name, *args, **options):
    """
    Raise a controlled command error.
    """
    options["stderr"].write("blocked\n")
    raise CommandError("Execution failed.")

  result = execution_control.execute_architecture_control_scope(
    ArchitectureControlScope.for_all(),
    command_runner=fake_command_runner,
    record_store=FakeExecutionRecordStore(),
  )

  assert result.succeeded is False
  assert result.status == "failed"
  assert result.message == "Execution failed."
  assert result.error_lines == (
    "blocked",
    "Execution failed.",
  )
  assert result.error_tail == (
    "blocked",
    "Execution failed.",
  )
  assert result.error_truncated is False


def test_execute_architecture_control_scope_enforces_architecture_guard(
  monkeypatch,
) -> None:
  """
  Verify controlled execution enforces Architecture Guard during command execution.
  """
  _patch_control_dependencies(monkeypatch)
  monkeypatch.delenv("ELEVATA_ARCH_MODE", raising=False)

  captured = {}

  def fake_command_runner(command_name, *args, **options):
    """
    Capture Architecture Guard mode during command execution.
    """
    captured["arch_mode"] = execution_control.os.environ.get("ELEVATA_ARCH_MODE")

  execution_control.execute_architecture_control_scope(
    ArchitectureControlScope.for_all(),
    command_runner=fake_command_runner,
    record_store=FakeExecutionRecordStore(),
  )

  assert captured["arch_mode"] == "enforce"
  assert execution_control.os.environ.get("ELEVATA_ARCH_MODE") is None


def test_execute_architecture_control_scope_runs_target_dataset_without_dependencies(
  monkeypatch,
) -> None:
  """
  Verify controlled execution can run a TargetDataset without upstream dependencies.
  """
  _patch_control_dependencies(monkeypatch)

  calls = {}

  def fake_command_runner(command_name, *args, **options):
    """
    Capture command invocation.
    """
    calls["command_name"] = command_name
    calls["args"] = args
    calls["options"] = options

  scope = ArchitectureControlScope(
    mode="target_dataset",
    schema_short="bizcore",
    target_name="Customer",
    dataset_key="bizcore.Customer",
  )

  result = execution_control.execute_architecture_control_scope(
    scope,
    no_deps=True,
    command_runner=fake_command_runner,
    record_store=FakeExecutionRecordStore(),
  )

  assert result.succeeded is True
  assert calls["command_name"] == "elevata_load"
  assert calls["args"] == ("Customer",)
  assert calls["options"]["schema_short"] == "bizcore"
  assert calls["options"]["execute"] is True
  assert calls["options"]["no_deps"] is True


def test_execute_architecture_control_scope_rejects_changed_impact_plan(
  monkeypatch,
) -> None:
  """
  Verify execution rejects a preview bound to another impact plan.
  """
  scope = ArchitectureControlScope.for_all()
  decision_counts = {
    "REUSE": 1,
    "REVALIDATE": 0,
    "INCREMENTAL_EXECUTE": 0,
    "FULL_REBUILD": 0,
    "BLOCKED": 0,
  }
  current_plan = SimpleNamespace(
    scope_key="all",
    report_fingerprint="report-1",
    plan_fingerprint="impact-current",
    assessed_count=1,
    decision_counts=decision_counts,
    items=(
      SimpleNamespace(dataset_key="raw.customer"),
    ),
  )
  context = SimpleNamespace(
    scope=scope,
    report=SimpleNamespace(report_fingerprint="report-1"),
    execution_impact_plan=current_plan,
    execution_impact_plan_error=None,
  )
  stale_binding = ArchitectureExecutionImpactBinding(
    plan_fingerprint="impact-stale",
    assessed_count=1,
    decision_counts=tuple(decision_counts.items()),
  )

  monkeypatch.setattr(
    execution_control,
    "build_architecture_control_context",
    lambda selected_scope, **kwargs: context,
  )
  monkeypatch.setattr(
    execution_control,
    "resolve_architecture_execution_scope",
    lambda selected_scope, *, no_deps=False: SimpleNamespace(
      roots=(),
      execution_order=(),
      root_dataset_keys=("raw.customer",),
      execution_dataset_keys=("raw.customer",),
      dependency_mode="with_dependencies",
    ),
  )
  monkeypatch.setattr(
    execution_control,
    "build_architecture_execution_preview",
    lambda selected_scope, *,
    control_context=None,
    no_deps=False,
    execution_scope_resolution=None: _preview(
      impact_plan_binding=stale_binding,
      execution_dataset_keys=("raw.customer",),
    ),
  )

  def fail_command_runner(*args, **kwargs):
    raise AssertionError(
      "The load command must not run with a stale impact binding."
    )

  with pytest.raises(
    execution_control.ArchitectureControlledExecutionError,
    match="Execution Impact Plan changed",
  ):
    execution_control.execute_architecture_control_scope(
      scope,
      command_runner=fail_command_runner,
      record_store=FakeExecutionRecordStore(),
    )


def test_controlled_execution_passes_impact_selection_and_records_outcomes(
  monkeypatch,
) -> None:
  """
  Verify the exact bound plan drives the internal load selection and audit.
  """
  scope = ArchitectureControlScope.for_all()
  decision_counts = {
    "REUSE": 1,
    "REVALIDATE": 0,
    "INCREMENTAL_EXECUTE": 0,
    "FULL_REBUILD": 1,
    "BLOCKED": 0,
  }
  impact_plan = SimpleNamespace(
    scope_key="all",
    report_fingerprint="report-1",
    plan_fingerprint="impact-plan-1",
    assessed_count=2,
    decision_counts=decision_counts,
    items=(
      SimpleNamespace(
        dataset_key="raw.a",
        decision="REUSE",
      ),
      SimpleNamespace(
        dataset_key="core.b",
        decision="FULL_REBUILD",
      ),
    ),
  )
  from metadata.architecture.state import ArchitectureState, DatasetState
  retired = DatasetState(dataset_key="bizcore.retired", schema_short_name="bizcore",
                         dataset_name="retired", materialization_type="table",
                         incremental_strategy="full", historize=False, is_hist=False, active=True)
  live_datasets = tuple(
    DatasetState(dataset_key=key, schema_short_name=key.split(".")[0],
                 dataset_name=key.split(".")[1], materialization_type="table",
                 incremental_strategy="full", historize=False, is_hist=False, active=True)
    for key in ("raw.a", "core.b")
  )
  previous_state = ArchitectureState(datasets=live_datasets + (retired,))
  current_state = ArchitectureState(datasets=live_datasets)
  context = SimpleNamespace(
    scope=scope,
    baseline_resolution=SimpleNamespace(previous_state=previous_state),
    current_state=current_state,
    report=SimpleNamespace(report_fingerprint="report-1",
      previous_fingerprint=previous_state.fingerprint,
      current_fingerprint=current_state.fingerprint,
      migration_actions=(SimpleNamespace(action_type="RETIRE_DATASET", strategy="METADATA_ONLY",
                                          dataset_key="bizcore.retired"),),
      policy_decisions=(SimpleNamespace(action_type="RETIRE_DATASET", status="METADATA_ONLY",
                                         dataset_key="bizcore.retired"),),
    ),
    execution_impact_plan=impact_plan,
    execution_impact_plan_error=None,
  )
  binding = ArchitectureExecutionImpactBinding(
    plan_fingerprint="impact-plan-1",
    assessed_count=2,
    decision_counts=tuple(decision_counts.items()),
  )
  preview = _preview(
    impact_plan_binding=binding,
    execution_dataset_keys=("raw.a", "core.b"),
  )

  monkeypatch.setattr(
    execution_control,
    "resolve_architecture_execution_scope",
    lambda selected_scope, *, no_deps=False: SimpleNamespace(
      roots=(),
      execution_order=(),
      root_dataset_keys=("core.b",),
      execution_dataset_keys=("raw.a", "core.b"),
      dependency_mode="with_dependencies",
    ),
  )
  monkeypatch.setattr(
    execution_control,
    "build_architecture_control_context",
    lambda selected_scope, **kwargs: context,
  )
  monkeypatch.setattr(
    execution_control,
    "build_architecture_execution_preview",
    lambda selected_scope, **kwargs: preview,
  )

  captured = {}

  def fake_command_runner(command_name, *args, **options):
    selection = options["execution_impact_selection"]
    collector = options["execution_outcome_collector"]

    assert isinstance(selection, ExecutionImpactSelection)
    captured["selection"] = selection
    captured["retirement"] = options["approved_retirement_selection"]
    collector.extend((
      {
        "status": "skipped",
        "kind": "impact_reuse",
        "dataset": "raw.a",
        "impact_decision": "REUSE",
      },
      {
        "status": "success",
        "kind": "sql",
        "dataset": "core.b",
        "impact_decision": "FULL_REBUILD",
      },
    ))

  store = FakeExecutionRecordStore()
  result = execution_control.execute_architecture_control_scope(
    scope,
    command_runner=fake_command_runner,
    record_store=store,
  )

  assert result.succeeded is True
  assert captured["selection"].dataset_decisions == (
    ("raw.a", "REUSE"),
    ("core.b", "FULL_REBUILD"),
  )
  assert tuple(
    outcome["dataset"]
    for outcome in result.execution_outcomes
  ) == ("raw.a", "core.b")
  assert store.saved_record.execution_outcomes == result.execution_outcomes
  assert captured["retirement"].dataset_keys == ("bizcore.retired",)
  assert "approved_retirement_selection" not in result.command_options
  assert "execution_impact_selection" not in result.command_options
  assert "execution_outcome_collector" not in result.command_options


def test_controlled_execution_rejects_stale_displayed_preview(monkeypatch):
  _patch_control_dependencies(monkeypatch)
  def forbidden_runner(*args, **kwargs):
    pytest.fail("A stale preview must not reach the load command")
  with pytest.raises(execution_control.ArchitectureControlledExecutionError, match="Execution preview changed"):
    execution_control.execute_architecture_control_scope(
      ArchitectureControlScope.for_all(), expected_preview_fingerprint="stale-preview",
      command_runner=forbidden_runner, record_store=FakeExecutionRecordStore(),
    )


def test_controlled_execution_passes_effective_delete_policy_to_runner(monkeypatch):
  _patch_control_dependencies(monkeypatch)
  preview = _preview(root_dataset_keys=("bizcore.Customer",), execution_dataset_keys=("bizcore.Customer",))
  preview.merge_delete_dataset_keys = ("bizcore.Customer",)
  monkeypatch.setattr(execution_control, "build_architecture_execution_preview", lambda *args, **kwargs: preview)
  calls = []
  def runner(*args, **options):
    calls.append(options["expected_merge_delete_dataset_keys"])
  result = execution_control.execute_architecture_control_scope(
    ArchitectureControlScope.for_all(), expected_preview_fingerprint=preview.preview_fingerprint,
    command_runner=runner, record_store=FakeExecutionRecordStore(),
  )
  assert result.succeeded
  assert calls == [["bizcore.Customer"]]


def _bind_rebuild_service_fixture(monkeypatch, review_fixture, scope):
  from unittest.mock import Mock
  from metadata.architecture import controlled_rebuild_review as review_module

  context = review_fixture.context
  preview = review_fixture.preview
  context.scope = scope
  preview.scope_label = scope.label
  preview.gate.message = "Current Architecture Control gate is not ready."
  plan = context.execution_impact_plan
  plan.scope_key = scope.key
  plan.report_fingerprint = context.report.report_fingerprint
  plan.assessed_count = len(plan.items)
  plan.decision_counts = {"INCREMENTAL_EXECUTE": len(plan.items)}
  preview.impact_plan_binding = ArchitectureExecutionImpactBinding(
    plan_fingerprint=plan.plan_fingerprint, assessed_count=plan.assessed_count,
    decision_counts=tuple(plan.decision_counts.items()),
  )
  resolution = review_fixture.proposal.plan.execution_scope_binding
  resolve = Mock(return_value=resolution)
  build_context = Mock(return_value=context)
  build_preview = Mock(return_value=preview)
  monkeypatch.setattr(execution_control, "resolve_architecture_execution_scope", resolve)
  monkeypatch.setattr(execution_control, "build_architecture_control_context", build_context)
  monkeypatch.setattr(execution_control, "build_architecture_execution_preview", build_preview)
  graph = Mock(return_value=review_fixture.f.graph)
  monkeypatch.setattr(review_module, "build_controlled_rebuild_graph", graph)
  monkeypatch.setattr(review_module, "prepare_rebuild_source_coverage", lambda **kw: review_fixture.source)
  monkeypatch.setattr(review_module, "prepare_retained_rebuild_coverage", lambda **kw: review_fixture.retained)
  monkeypatch.setattr(review_module, "prepare_history_resets", lambda **kw: review_fixture.history)
  monkeypatch.setattr(review_module, "build_controlled_rebuild_review",
                      Mock(side_effect=AssertionError("Must reuse the existing context and preview")))
  return review_fixture.review(), resolve, build_context, build_preview, graph


def _source_rebuild_service_fixture(monkeypatch):
  from metadata.architecture.controlled_rebuild_review import ControlledRebuildConfirmation
  from tests.test_controlled_rebuild_dataset_execution import Fixture
  from tests.test_controlled_rebuild_planning import HIST

  f = Fixture()
  scope = ArchitectureControlScope.for_all()
  review, resolve, build_context, build_preview, graph = _bind_rebuild_service_fixture(monkeypatch, f.f, scope)
  assert review.fingerprint == f.review.fingerprint
  confirmation = ControlledRebuildConfirmation(
    expected_review_fingerprint=review.fingerprint, source_dataset_ids=(1,),
    reset_history_dataset_keys=(HIST,), confirmed_history_reset_dataset_keys=(HIST,),
  )
  return f, scope, review, confirmation, resolve, build_context, build_preview, graph


def _collect_source_rebuild_outcomes(f, collector):
  from tests.test_controlled_rebuild_planning import RAW

  for key, decision in f.review.execution_selection.effective_dataset_decisions:
    row = f.run(key)
    assert row["status"] == "success", row
    if key == RAW:
      row["raw_rebuild_coverage"] = f.raw.evidence_for(key).to_dict()
    collector.append({**row, "impact_decision": decision})
  f.guard.require_complete()


def test_controlled_initial_load_passes_fresh_review_to_existing_command_and_records_exact_intent(monkeypatch):
  import json
  import os
  from metadata.architecture.controlled_rebuild_batch import ControlledRebuildBatchRequest
  from metadata.architecture.execution_record import render_architecture_execution_record_json
  from tests.test_controlled_rebuild_planning import RAW, STAGE, BASE, HIST

  f, scope, review, confirmation, resolve, build_context, build_preview, graph = _source_rebuild_service_fixture(monkeypatch)
  monkeypatch.setenv("ELEVATA_ARCH_MODE", "compare")
  store = FakeExecutionRecordStore()

  def runner(command_name, *args, **options):
    assert command_name == "elevata_load" and args == ()
    assert options["all_datasets"] is True
    assert options["execute"] is True and options["no_deps"] is False
    assert os.environ["ELEVATA_ARCH_MODE"] == "enforce"
    request = options["controlled_rebuild_request"]
    assert isinstance(request, ControlledRebuildBatchRequest)
    assert request.review == review
    assert request.expected_review_fingerprint == confirmation.expected_review_fingerprint
    assert request.confirmed_history_reset_dataset_keys == (HIST,)
    assert options["execution_impact_selection"] == review.execution_selection.original_selection
    assert options["expected_merge_delete_dataset_keys"] == list(review.execution_selection.original_merge_delete_dataset_keys)
    _collect_source_rebuild_outcomes(f, options["execution_outcome_collector"])

  result = execution_control.execute_architecture_control_scope(
    scope, actor="Ilona", expected_preview_fingerprint=review.architecture_preview_fingerprint,
    controlled_rebuild_confirmation=confirmation, command_runner=runner, record_store=store,
  )
  assert result.succeeded, result.message
  assert result.message == "Controlled Initial Load completed for All datasets by Ilona."
  assert os.environ["ELEVATA_ARCH_MODE"] == "compare"
  resolve.assert_called_once_with(scope, no_deps=False)
  build_context.assert_called_once_with(scope, execution_dataset_keys=(RAW, STAGE, BASE, HIST),
                                       dependency_mode="with_dependencies")
  build_preview.assert_called_once()
  graph.assert_called_once()
  assert "controlled_rebuild_request" not in result.command_options
  assert result.controlled_rebuild["review"] == review.to_dict()
  assert result.controlled_rebuild["confirmed_history_reset_dataset_keys"] == [HIST]
  payload = json.loads(render_architecture_execution_record_json(store.saved_record))
  assert payload["record_version"] == 5
  assert payload["controlled_rebuild"] == json.loads(json.dumps(result.controlled_rebuild))
  assert payload["execution_impact_plan"]["plan_fingerprint"] == review.impact_plan_fingerprint
  assert payload["execution_outcomes"][0]["raw_rebuild_coverage"]["dataset_key"] == RAW
  assert payload["execution_outcomes"][-1]["history_reset"]["operation"] == "DROP_CREATE"
  assert payload["record_fingerprint"] == result.execution_record_fingerprint


@pytest.mark.parametrize("case", ("stale", "reset_unconfirmed", "gate_blocked", "untrusted_request"))
def test_controlled_initial_load_rejects_unconfirmed_request_before_loading(monkeypatch, case):
  from dataclasses import replace
  from unittest.mock import Mock

  f, scope, review, confirmation, resolve, build_context, build_preview, graph = _source_rebuild_service_fixture(monkeypatch)
  if case == "stale":
    confirmation = replace(confirmation, expected_review_fingerprint="stale")
  elif case == "reset_unconfirmed":
    confirmation = replace(confirmation, confirmed_history_reset_dataset_keys=())
  elif case == "gate_blocked":
    f.f.preview.gate.can_execute = False
  else:
    confirmation = review  # a caller must never submit a ready-made review/permit
  runner = Mock()
  store = FakeExecutionRecordStore()

  with pytest.raises(execution_control.ArchitectureControlledExecutionError):
    execution_control.execute_architecture_control_scope(
      scope, controlled_rebuild_confirmation=confirmation, command_runner=runner, record_store=store,
    )
  runner.assert_not_called()
  assert store.saved_record is None
  if case in {"gate_blocked", "untrusted_request"}:
    graph.assert_not_called()


@pytest.mark.parametrize("case", ("command_failed", "no_outcomes", "wrong_decision", "missing_raw", "missing_history"))
def test_controlled_initial_load_failure_keeps_confirmed_intent_and_actual_outcomes(monkeypatch, case):
  f, scope, review, confirmation, *_ = _source_rebuild_service_fixture(monkeypatch)
  store = FakeExecutionRecordStore()

  def runner(command_name, *args, **options):
    collector = options["execution_outcome_collector"]
    if case == "command_failed":
      collector.append({"dataset": f.review.execution_selection.original_selection.dataset_keys[0],
                        "status": "error", "message": "RAW failed"})
      raise CommandError("RAW failed")
    if case == "no_outcomes":
      return
    _collect_source_rebuild_outcomes(f, collector)
    if case == "wrong_decision":
      collector[0]["impact_decision"] = "REUSE"
    elif case == "missing_raw":
      collector[0].pop("raw_rebuild_coverage")
    elif case == "missing_history":
      collector[-1].pop("history_reset")

  result = execution_control.execute_architecture_control_scope(
    scope, controlled_rebuild_confirmation=confirmation, command_runner=runner, record_store=store,
  )
  assert not result.succeeded
  assert store.saved_record.status == "failed"
  assert store.saved_record.to_dict()["record_version"] == 5
  assert result.controlled_rebuild["review"] == review.to_dict()
  assert store.saved_record.execution_outcomes == result.execution_outcomes


def test_target_only_bizcore_rebuild_uses_existing_command_scope_without_raw_tasks(monkeypatch):
  from metadata.architecture.controlled_rebuild_review import ControlledRebuildConfirmation
  from tests import test_controlled_rebuild_retained_coverage as retained_fixture
  from tests.test_controlled_rebuild_planning import BASE, BIZ, context as plan_context
  from tests.test_controlled_rebuild_review import ReviewFixture

  # Match the fixture's reviewed scope key to the actual existing target selection.
  monkeypatch.setattr(retained_fixture, "context", lambda **kw: plan_context(**(kw | {"scope_key": BIZ})))
  f = ReviewFixture()
  scope = ArchitectureControlScope.from_target_dataset(f.f.targets[BIZ])
  review, resolve, *_ = _bind_rebuild_service_fixture(monkeypatch, f, scope)
  request = ControlledRebuildConfirmation(review.fingerprint, bizcore_dataset_keys=(BIZ,))
  assert review.proposal.plan.scope_key == BIZ
  assert [c.dataset_key for c in review.retained_preparation.retained_contracts] == [BASE]

  def runner(command_name, *args, **options):
    assert command_name == "elevata_load"
    assert args == (BIZ.split(".", 1)[1],)
    assert options["schema_short"] == "bizcore" and options["no_deps"] is True
    assert "all_datasets" not in options
    batch_request = options["controlled_rebuild_request"]
    assert batch_request.review.execution_selection.effective_dataset_decisions == ((BIZ, "FULL_REBUILD"),)
    assert not batch_request.review.source_preparation.raw_contracts
    options["execution_outcome_collector"].append({
      "dataset": BIZ, "status": "success", "load_run_id": "biz-load",
      "impact_decision": "FULL_REBUILD", "controlled_rebuild_action": "FULL_REBUILD",
    })

  result = execution_control.execute_architecture_control_scope(
    scope, no_deps=True, controlled_rebuild_confirmation=request,
    command_runner=runner, record_store=FakeExecutionRecordStore(),
  )
  assert result.succeeded, result.message
  resolve.assert_called_once_with(scope, no_deps=True)
  assert result.execution_dataset_keys == (BIZ,)
  assert result.dependency_mode == "target_only"


def test_controlled_rebuild_keeps_partial_load_root_contract(monkeypatch):
  from metadata.architecture.controlled_rebuild_review import ControlledRebuildConfirmation
  from tests import test_controlled_rebuild_retained_coverage as retained_fixture
  from tests.test_controlled_rebuild_dataset_execution import Fixture
  from tests.test_controlled_rebuild_planning import BASE, HIST, context as plan_context

  scope = ArchitectureControlScope.for_partial_load("products_refresh")
  monkeypatch.setattr(retained_fixture, "context", lambda **kw: plan_context(**(kw | {"scope_key": scope.key})))
  f = Fixture()
  review, resolve, *_ = _bind_rebuild_service_fixture(monkeypatch, f.f, scope)
  request = ControlledRebuildConfirmation(review.fingerprint, source_dataset_ids=(1,),
                                          reset_history_dataset_keys=(HIST,),
                                          confirmed_history_reset_dataset_keys=(HIST,))

  def runner(command_name, *args, **options):
    assert command_name == "elevata_load" and args == ()
    assert options["partial_load_name"] == "products_refresh"
    assert options["no_deps"] is False
    assert options["expected_partial_load_root_keys"] == (BASE, HIST)
    assert "all_datasets" not in options
    _collect_source_rebuild_outcomes(f, options["execution_outcome_collector"])

  result = execution_control.execute_architecture_control_scope(
    scope, controlled_rebuild_confirmation=request,
    command_runner=runner, record_store=FakeExecutionRecordStore(),
  )
  assert result.succeeded, result.message
  resolve.assert_called_once_with(scope, no_deps=False)
  assert result.root_dataset_keys == (BASE, HIST)
  assert result.scope_mode == "partial_load"
