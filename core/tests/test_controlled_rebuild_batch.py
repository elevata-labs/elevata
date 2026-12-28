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
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from metadata.architecture.controlled_rebuild_batch import (
  ControlledRebuildBatchRequest, wrap_controlled_rebuild_dataset_runner, require_controlled_rebuild_outcomes,
)
from metadata.architecture.controlled_rebuild_review import ControlledRebuildReviewError
from metadata.architecture.controlled_rebuild_dataset_execution import ControlledRebuildDatasetExecutionError
from tests.test_controlled_rebuild_dataset_execution import Fixture
from tests.test_controlled_rebuild_planning import RAW, STAGE, BASE, HIST, BIZ, execution_resolution


def request_for(f):
  return ControlledRebuildBatchRequest(
    f.review, f.review.fingerprint, f.review.proposal.plan.history_reset_dataset_keys,
  )


def binding_for(f):
  selection = f.review.execution_selection
  plan = f.review.proposal.plan
  return {
    "scope_key": plan.scope_key,
    "execution_scope_resolution": plan.execution_scope_binding,
    "original_selection": selection.original_selection,
    "original_merge_delete_dataset_keys": selection.original_merge_delete_dataset_keys,
    "profile": f.runtime["profile"], "target_system": f.runtime["target_system"],
  }


class ControlledRebuildBatchTests(unittest.TestCase):
  def test_batch_uses_effective_decisions_only_after_exact_original_binding(self):
    f = Fixture()
    request = request_for(f)
    binding = binding_for(f)
    selection = request.require_selection(**binding)
    self.assertEqual(selection.original_selection.decisions_by_key[BASE], "INCREMENTAL_EXECUTE")
    self.assertEqual(selection.effective_decisions_by_key[BASE], "FULL_REBUILD")
    self.assertEqual(selection.effective_decisions_by_key[HIST], "INCREMENTAL_EXECUTE")
    self.assertEqual(selection.original_selection.dataset_keys, (RAW, STAGE, BASE, HIST))

  def test_batch_rejects_stale_confirmation_and_changed_scope_runtime_or_original_decisions(self):
    f = Fixture()
    request = request_for(f)
    binding = binding_for(f)
    for wrong in (
      replace(request, expected_review_fingerprint="wrong"),
      replace(request, confirmed_history_reset_dataset_keys=()),
    ):
      with self.assertRaises(ControlledRebuildReviewError):
        wrong.require_selection(**binding)
    for override in (
      {"scope_key": "other"},
      {"execution_scope_resolution": execution_resolution(RAW, STAGE, BASE, HIST, roots=(BASE,))},
      {"execution_scope_resolution": execution_resolution(BASE, target_only=True)},
      {"original_selection": replace(binding["original_selection"], plan_fingerprint="changed")},
      {"original_merge_delete_dataset_keys": (BASE,)},
      {"original_merge_delete_dataset_keys": None},
      {"profile": SimpleNamespace(name="another")},
      {"target_system": SimpleNamespace(short_name="another")},
    ):
      with self.subTest(override=override), self.assertRaises(ControlledRebuildReviewError):
        request.require_selection(**(binding | override))
    self.assertEqual(f.calls, [])

  def test_target_only_bizcore_keeps_exact_existing_scope_and_retained_input(self):
    from tests.test_controlled_rebuild_review import ReviewFixture
    f = ReviewFixture()
    review = f.review()
    request = ControlledRebuildBatchRequest(review, review.fingerprint)
    selection = request.require_selection(
      scope_key=review.proposal.plan.scope_key,
      execution_scope_resolution=review.proposal.plan.execution_scope_binding,
      original_selection=review.execution_selection.original_selection, original_merge_delete_dataset_keys=(),
      profile=f.f.profile, target_system=f.f.system,
    )
    self.assertEqual(selection.effective_dataset_decisions, ((BIZ, "FULL_REBUILD"),))
    self.assertEqual(tuple(c.dataset_key for c in review.retained_preparation.retained_contracts), (BASE,))
    self.assertEqual(review.source_preparation.raw_contracts, ())

  def test_batch_preflight_rechecks_state_graph_and_coverage_before_returning_guard(self):
    f = Fixture()
    request = request_for(f)
    binding = binding_for(f)
    states = dict(current_state=f.f.f.current, previous_state=f.f.f.previous)
    runtime = dict(engine=f.engine, batch_run_id="batch")
    module = "metadata.architecture.controlled_rebuild_batch"
    with patch(module + ".build_controlled_rebuild_graph", return_value=f.f.f.graph) as graph,          patch(module + ".ControlledRebuildDatasetExecution.from_current_metadata", return_value=f.guard) as prepare:
      for override in (
        {"current_state": None},
        {"previous_state": replace(f.f.f.previous, datasets=())},
      ):
        with self.subTest(override=override), self.assertRaisesRegex(ControlledRebuildReviewError, "baseline changed"):
          request.prepare_runtime(**(binding | states | runtime | override))
      graph.assert_not_called()
      prepare.assert_not_called()
      self.assertIs(request.prepare_runtime(**(binding | states | runtime)), f.guard)
      graph.assert_called_once_with(current_state=f.f.f.current)
      prepare.assert_called_once_with(
        review=f.review, expected_review_fingerprint=f.review.fingerprint,
        confirmed_history_reset_dataset_keys=(HIST,), graph=f.f.f.graph,
        execution_scope_resolution=binding["execution_scope_resolution"],
        current_state=f.f.f.current, **f.runtime,
      )

  def test_stale_graph_prevents_runtime_preparation(self):
    from metadata.architecture.controlled_rebuild_execution_selection import ControlledRebuildExecutionSelectionError
    from metadata.architecture.controlled_rebuild_scope import RebuildDependencyEdge
    from tests.test_controlled_rebuild_planning import graph, FACT

    f = Fixture()
    request = request_for(f)
    module = "metadata.architecture.controlled_rebuild_batch"
    changed = graph(extra_edges=(RebuildDependencyEdge(BASE, FACT, "lineage"),))
    with patch(module + ".build_controlled_rebuild_graph", return_value=changed), \
         patch(module + ".ControlledRebuildDatasetExecution.from_current_metadata") as prepare:
      with self.assertRaises(ControlledRebuildExecutionSelectionError):
        request.prepare_runtime(current_state=f.f.f.current, previous_state=f.f.f.previous,
                                engine=f.engine, batch_run_id="batch", **binding_for(f))
      prepare.assert_not_called()

  def test_batch_callback_preserves_existing_arguments_and_current_load_run_id(self):
    f = Fixture()
    f.run_base()
    decision = f.review.execution_selection.effective_decisions_by_key[HIST]
    target = f.target_for(HIST)
    def existing_runner(**options):
      self.assertIs(options["target_dataset"], target)
      self.assertEqual(options["impact_decision"], decision)
      self.assertEqual(options["attempt_no"], 1)
      self.assertEqual(options["batch_run_id"], "batch")
      self.assertEqual(options["load_plan_override"], None)
      self.assertTrue(options["load_run_id"])
      f.guard.check_active_attempt(
        target_dataset=target, impact_decision=decision, load_run_id=options["load_run_id"], **f.runtime,
      )
      f.guard.reset_history_before_load(
        target_dataset=target, load_run_id=options["load_run_id"], dialect=f.dialect,
        engine=f.engine, resolve_base=lambda target: f.target_for(BASE), recreate_table=f.recreate_table,
      )
      f.calls.append("SCD2")
      return {"dataset": HIST, "load_run_id": options["load_run_id"], "status": "success"}
    run = wrap_controlled_rebuild_dataset_runner(runtime=f.guard, run_dataset_fn=existing_runner)
    result = run(target_dataset=target, load_run_id=None, impact_decision=decision,
                 attempt_no=1, batch_run_id="batch", load_plan_override=None)
    self.assertEqual(result["status"], "success")
    self.assertEqual(result["controlled_rebuild_action"], "RESET_HISTORY")
    self.assertEqual(result["history_reset"]["operation"], "DROP_CREATE")
    f.guard.require_complete()
    before = list(f.calls)
    self.assertEqual(run(target_dataset=target, load_run_id=None, impact_decision=decision,
                         attempt_no=2, batch_run_id="batch", load_plan_override=None)["status"], "error")
    self.assertEqual(f.calls, before)

  def test_collected_execution_metadata_preserves_exact_confirmed_coverage(self):
    from copy import deepcopy

    f = Fixture()
    outcomes = []
    for key, decision in f.review.execution_selection.effective_dataset_decisions:
      row = f.run(key)
      self.assertEqual(row["status"], "success")
      if key == RAW:
        row["raw_rebuild_coverage"] = f.raw.evidence_for(key).to_dict()
      outcomes.append(row | {"impact_decision": decision})
    f.guard.require_complete()
    require_controlled_rebuild_outcomes(outcomes, f.review)

    # The service never re-queries the warehouse, but cannot certify a
    # successful execution record whose collected evidence was lost/changed.
    before = list(f.calls)
    for index, key, wrong in (
      (0, "impact_decision", "REUSE"),
      (0, "raw_rebuild_coverage", None),
      (1, "status", "skipped"),
      (2, "controlled_rebuild_action", "CONFIGURED_LOAD"),
      (3, "history_reset", None),
      (3, "history_reset", outcomes[3]["history_reset"] | {"base_load_run_id": "wrong"}),
      (3, "history_reset", outcomes[3]["history_reset"] | {"operation": "DELETE"}),
    ):
      with self.subTest(key=key, wrong=wrong):
        corrupted = deepcopy(outcomes)
        corrupted[index][key] = wrong
        with self.assertRaises(ControlledRebuildDatasetExecutionError):
          require_controlled_rebuild_outcomes(corrupted, f.review)
    with self.assertRaises(ControlledRebuildDatasetExecutionError):
      require_controlled_rebuild_outcomes(outcomes[:-1], f.review)
    self.assertEqual(f.calls, before)

  def test_batch_callback_cannot_skip_required_inputs(self):
    f = Fixture()
    original = Mock()
    run = wrap_controlled_rebuild_dataset_runner(runtime=f.guard, run_dataset_fn=original)
    result = run(target_dataset=f.target_for(BASE), load_run_id="base", impact_decision="FULL_REBUILD",
                 batch_run_id="batch", attempt_no=1, load_plan_override=None)
    self.assertEqual(result["status"], "error")
    original.assert_not_called()
    with self.assertRaises(ControlledRebuildDatasetExecutionError):
      f.guard.require_complete()


def _exercise_command_batch(monkeypatch, tmp_path, *, controlled=True, fail_raw=False,
                            fail_completion=False, pending_publication=False):
  """Exercise the actual command + ordinary executor, without warehouse I/O."""
  from metadata.management.commands import elevata_load as mod
  from metadata.architecture import controlled_rebuild_batch as batch
  from metadata.architecture.controlled_rebuild_dataset_execution import ControlledRebuildDatasetExecution
  from metadata.architecture.controlled_rebuild_raw_execution import ControlledRebuildRawExecution
  from metadata.execution.executor import ExecutionPlan, ExecutionStep
  from tests.test_rebuild_source_coverage import result_for

  f = Fixture()
  targets = [f.target_for(k) for k in (RAW, STAGE, BASE, HIST)]
  keys = (RAW, STAGE, BASE, HIST)
  for td in targets:
    td.id = td.pk

  f.dialect.DIALECT_NAME = f.runtime["target_system"].type
  f.dialect.get_execution_engine = lambda system: f.engine
  monkeypatch.setenv("ELEVATA_ARCH_MODE", "enforce")
  monkeypatch.setattr(mod, "AUTO_PROVISION_TABLES", True)
  monkeypatch.setattr(mod, "load_profile", lambda _: f.runtime["profile"])
  monkeypatch.setattr(mod, "get_target_system", lambda _: f.runtime["target_system"])
  monkeypatch.setattr(mod, "get_active_dialect", lambda _: f.dialect)
  # This is the already-resolved execution scope of the fixture, not a
  # secondary scheduler or an expansion of the initial-load selection.
  manager = Mock()
  manager.filter.return_value = targets[2:]
  manager.select_related.return_value.get.side_effect = lambda *, pk: next(td for td in targets if td.pk == pk)
  monkeypatch.setattr(mod, "TargetDataset", SimpleNamespace(objects=manager))
  monkeypatch.setattr(mod, "resolve_execution_order_all", lambda roots: targets)
  monkeypatch.setattr(mod, "_fingerprint_for_execution_ids", lambda ids: "unchanged")
  monkeypatch.setattr(mod, "calendar_for_dataset", lambda td: None)
  monkeypatch.setattr(mod, "build_execution_plan", lambda *, batch_run_id, execution_order: ExecutionPlan(
    batch_run_id=batch_run_id,
    steps=[ExecutionStep(td.id, key, parents) for td, key, parents in
           zip(execution_order, keys, ((), (RAW,), (STAGE,), (BASE,)))],
  ))
  monkeypatch.setattr(mod, "resolve_architecture_artifact_context", lambda **kwargs: object())
  # The execution guard now reads both the applied projection and the durable
  # publication marker. Use a real isolated store, not an opaque sentinel,
  # so these checks remain active in the actual command under test.
  from metadata.architecture.store import ArchitectureStateStore
  from metadata.architecture.consumer_key_serving import publication_pending_path
  state_store = ArchitectureStateStore(base_path=tmp_path / "architecture")
  state_store.save(f.f.f.previous)
  pending_path = publication_pending_path(state_store)
  if pending_publication:
    pending_path.write_text('{"status": "pending"}', encoding="utf-8")
  monkeypatch.setattr(mod, "ArchitectureStateStore", lambda **kwargs: state_store)
  monkeypatch.setattr(mod, "ArchitectureStateService", lambda: SimpleNamespace(
    build_current_state=lambda: f.f.f.current,
  ))
  monkeypatch.setattr(mod, "resolve_architecture_baseline", lambda **kwargs: SimpleNamespace(
    can_execute=True, source="recorded_state", previous_state=f.f.f.previous,
  ))
  monkeypatch.setattr(mod, "dataset_keys_from_execution_items", lambda *args, **kwargs: set(keys))
  monkeypatch.setattr(mod, "_apply_external_landing_evidence", lambda **kwargs: kwargs["result"])
  persist = Mock(return_value=(f.f.f.previous, f.f.f.current))
  monkeypatch.setattr(mod, "persist_applied_architecture_state", persist)
  snapshot = Mock()
  monkeypatch.setattr(mod, "_write_execution_snapshot_file_best_effort", snapshot)
  monkeypatch.setattr(mod, "_persist_load_run_snapshot_best_effort", Mock())
  monkeypatch.setattr(mod, "_persist_orchestration_skip_rows_best_effort", Mock())
  graph_builder = Mock(return_value=f.f.f.graph)
  monkeypatch.setattr(batch, "build_controlled_rebuild_graph", graph_builder)

  def prepare(**kwargs):
    f.runtime = dict(f.runtime, batch_run_id=kwargs["batch_run_id"])
    f.raw = ControlledRebuildRawExecution(
      proposal=f.f.proposal, graph=f.f.f.graph, preparation=f.f.source,
      current_preparation=f.f.source, **f.runtime,
    )
    f.guard = ControlledRebuildDatasetExecution(
      review=f.review, graph=f.f.f.graph, current_history_preparation=f.f.history,
      raw_execution=f.raw, state_reader=lambda td: f.f.f.current.datasets_by_key[
        f"{td.target_schema.short_name}.{td.target_dataset_name}"
      ], verify_structure=f.verify_structure, **f.runtime,
    )
    if fail_completion:
      def fail():
        raise ControlledRebuildDatasetExecutionError("Incomplete controlled coverage")
      f.guard.require_complete = fail
    return f.guard
  factory = Mock(side_effect=prepare)
  monkeypatch.setattr(batch.ControlledRebuildDatasetExecution, "from_current_metadata", factory)

  invoked = []
  def run_single(**kwargs):
    td = kwargs["target_dataset"]
    key = f"{td.target_schema.short_name}.{td.target_dataset_name}"
    guard = kwargs.get("controlled_rebuild_dataset_execution")
    invoked.append((key, kwargs["impact_decision"]))
    load_id = kwargs["load_run_id"]
    assert (guard is f.guard) if controlled else ("controlled_rebuild_dataset_execution" not in kwargs)
    if guard is not None:
      guard.check_active_attempt(
        target_dataset=td, impact_decision=kwargs["impact_decision"], load_run_id=load_id, **f.runtime,
      )
      if key == RAW and not fail_raw:
        contract, = f.f.source.raw_contracts
        f.raw.execute_raw(
          source_dataset=f.source, target_dataset=f.target, load_run_id=load_id,
          dialect=f.dialect, ingest=lambda mode: result_for(contract, 100) | {
            "load_run_id": load_id, "batch_run_id": f.runtime["batch_run_id"],
          },
          reload_metadata=lambda: (f.source, f.target),
        )
      if key == HIST:
        guard.reset_history_before_load(
          target_dataset=td, load_run_id=load_id, dialect=f.dialect, engine=f.engine,
          resolve_base=lambda target: f.target_for(BASE), recreate_table=f.recreate_table,
        )
        f.calls.append("SCD2")
    return {"dataset": key, "status": "error" if key == RAW and fail_raw else "success",
            "message": "RAW failed" if key == RAW and fail_raw else None,
            "load_run_id": load_id, "kind": "sql"}
  monkeypatch.setattr(mod, "run_single_target_dataset", run_single)

  collector = []
  cmd = mod.Command()
  options = dict(
    target_name=None, schema_short=None, all_datasets=True, dialect_name=None,
    target_system_name=None, execute=True, no_print=True, no_deps=False,
    execution_impact_selection=f.review.execution_selection.original_selection,
    expected_merge_delete_dataset_keys=[], execution_outcome_collector=collector,
    continue_on_error=True,
  )
  if controlled:
    options["controlled_rebuild_request"] = request_for(f)

  if pending_publication:
    with unittest.TestCase().assertRaisesRegex(mod.CommandError, "publication is pending recovery"):
      cmd.handle(**options)
    assert not invoked
    persist.assert_not_called()
    snapshot.assert_not_called()
    graph_builder.assert_not_called()
    factory.assert_not_called()
    assert state_store.load().fingerprint == f.f.f.previous.fingerprint
    assert pending_path.exists()
    return

  if fail_raw or fail_completion:
    with unittest.TestCase().assertRaises(mod.CommandError):
      cmd.handle(**options)
    persist.assert_not_called()
  else:
    cmd.handle(**options)
    persist.assert_called_once()

  payload = snapshot.call_args.kwargs["snapshot"]
  if controlled:
    graph_builder.assert_called_once()
    factory.assert_called_once()
    assert payload["controlled_rebuild"]["coverage_verified"] == (not (fail_raw or fail_completion))
    if fail_raw:
      assert invoked == [(RAW, "INCREMENTAL_EXECUTE")]
      assert collector[0]["status"] == "error"
      assert all(row["status_reason"] == "blocked_by_dependency" for row in collector[1:])
      assert "SCD2" not in f.calls
    else:
      assert invoked == [(RAW, "INCREMENTAL_EXECUTE"), (STAGE, "INCREMENTAL_EXECUTE"),
                         (BASE, "FULL_REBUILD"), (HIST, "INCREMENTAL_EXECUTE")]
      assert collector[-1]["history_reset"]["operation"] == "DROP_CREATE"
      assert payload["controlled_rebuild"]["dataset_evidence"][-1]["history_reset"]["operation"] == "DROP_CREATE"
    if fail_completion:
      assert payload["controlled_rebuild"]["completion_error"] == "Incomplete controlled coverage"
      assert all(row["status"] == "success" for row in collector)
  else:
    graph_builder.assert_not_called()
    factory.assert_not_called()
    assert invoked == [(key, "INCREMENTAL_EXECUTE") for key in keys]
    assert "controlled_rebuild" not in payload
    assert all("controlled_rebuild_action" not in row for row in collector)


def test_controlled_batch_runs_existing_executor_and_persists_only_after_complete_coverage(monkeypatch, tmp_path):
  _exercise_command_batch(monkeypatch, tmp_path)


def test_controlled_batch_uses_existing_dependency_failure_semantics(monkeypatch, tmp_path):
  _exercise_command_batch(monkeypatch, tmp_path, fail_raw=True)


def test_controlled_batch_cannot_advance_state_after_incomplete_coverage(monkeypatch, tmp_path):
  _exercise_command_batch(monkeypatch, tmp_path, fail_completion=True)


def test_ordinary_batch_does_not_construct_rebuild_runtime_or_change_impact(monkeypatch, tmp_path):
  _exercise_command_batch(monkeypatch, tmp_path, controlled=False)


def test_pending_consumer_key_publication_blocks_controlled_rebuild(monkeypatch, tmp_path):
  _exercise_command_batch(monkeypatch, tmp_path, pending_publication=True)


def test_pending_consumer_key_publication_blocks_ordinary_batch(monkeypatch, tmp_path):
  _exercise_command_batch(monkeypatch, tmp_path, controlled=False, pending_publication=True)


def test_controlled_rebuild_request_is_internal_and_must_use_guarded_execution(monkeypatch):
  from metadata.management.commands import elevata_load as mod

  f = Fixture()
  cmd = mod.Command()
  assert "controlled_rebuild_request" in cmd.stealth_options
  monkeypatch.setenv("ELEVATA_ARCH_MODE", "enforce")
  root_resolver = Mock()
  monkeypatch.setattr(mod.Command, "_resolve_target_dataset", root_resolver)
  options = dict(target_name="test", schema_short="bizcore", dialect_name=None, target_system_name=None,
                 execute=True, no_print=True, controlled_rebuild_request=request_for(f),
                 execution_impact_selection=f.review.execution_selection.original_selection,
                 expected_merge_delete_dataset_keys=[], execution_outcome_collector=[])
  for override in (
    {"execute": False}, {"no_plan_guard": True}, {"run_plan_path": "plan.json"},
    {"execution_impact_selection": None}, {"execution_outcome_collector": None},
    {"expected_merge_delete_dataset_keys": None}, {"controlled_rebuild_request": {}},
  ):
    with unittest.TestCase().assertRaises(mod.CommandError):
      cmd.handle(**(options | override))
  monkeypatch.setenv("ELEVATA_ARCH_MODE", "compare")
  with unittest.TestCase().assertRaises(mod.CommandError):
    cmd.handle(**options)
  root_resolver.assert_not_called()
