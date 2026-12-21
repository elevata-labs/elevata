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
import unittest

from metadata.architecture.controlled_rebuild_execution_selection import (
  ControlledRebuildExecutionSelectionError, build_controlled_rebuild_execution_selection,
  require_current_rebuild_execution_selection,
)
from metadata.architecture.controlled_rebuild_scope import RebuildDependencyEdge as Edge, RebuildDatasetNode as Node
from metadata.architecture.execution_impact import ExecutionImpactSelection
from tests.test_controlled_rebuild_planning import (
  RAW, STAGE, BASE, HIST, OTHER_RAW, OTHER, OTHER_HIST, BIZ, FACT, VIEW,
  FULL, graph, initial, identity, execution_resolution,
)
from tests.test_controlled_rebuild_review import ReviewFixture


def original(proposal, **decisions):
  return ExecutionImpactSelection(
    plan_fingerprint="e" * 64,
    dataset_decisions=tuple(
      (key, decisions.get(key, "INCREMENTAL_EXECUTE"))
      for key in proposal.plan.execution_scope_binding.execution_dataset_keys
    ),
  )


def bind(proposal, g, selection=None, deletes=()):
  return build_controlled_rebuild_execution_selection(
    proposal=proposal, graph=g, original_selection=selection if selection is not None else original(proposal),
    original_merge_delete_dataset_keys=deletes,
  )


class ControlledRebuildExecutionSelectionTests(unittest.TestCase):
  def test_bizcore_override_reuses_existing_full_rebuild_and_preserves_upstream_delete_policy(self):
    g = graph()
    p = initial(g, bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(
      RAW, STAGE, BASE, HIST, BIZ, roots=(BIZ,),
    ))
    base = original(p, **{RAW: "FULL_REBUILD", STAGE: "REUSE"})
    s = bind(p, g, base, deletes=(BASE, BIZ))
    self.assertEqual(s.original_selection, base)
    self.assertEqual(s.effective_dataset_decisions, (
      (RAW, "FULL_REBUILD"), (STAGE, "FULL_REBUILD"), (BASE, "INCREMENTAL_EXECUTE"),
      (HIST, "INCREMENTAL_EXECUTE"), (BIZ, "FULL_REBUILD"),
    ))
    self.assertEqual(s.merge_delete_dataset_keys, (BASE,))
    self.assertEqual(s.recreate_view_dataset_keys, (STAGE,))
    self.assertEqual(base.decisions_by_key[BIZ], "INCREMENTAL_EXECUTE")
    self.assertEqual(s.to_dict()["selection_fingerprint"], s.fingerprint)

  def test_target_only_does_not_invent_upstream_or_consumer_tasks(self):
    g = graph(extra_edges=(Edge(BIZ, VIEW, "lineage"),))
    p = initial(g, bizcore_dataset_keys=(BIZ,))
    s = bind(p, g, deletes=(BIZ,))
    self.assertEqual(s.effective_dataset_decisions, ((BIZ, "FULL_REBUILD"),))
    self.assertEqual(s.merge_delete_dataset_keys, ())
    self.assertEqual(s.recreate_view_dataset_keys, ())
    self.assertEqual(s.dependent_views_outside_scope, (VIEW,))
    # Physical dependency inspection remains with the ordinary runtime guard.

  def test_source_full_extract_preserves_existing_raw_decision_and_unselected_loads(self):
    g = graph()
    p = initial(g, source_dataset_ids=(1,), execution_scope_resolution=execution_resolution(
      RAW, STAGE, BASE, HIST, OTHER_RAW, OTHER, OTHER_HIST, BIZ, FACT, VIEW, FULL,
      roots=(BIZ, FACT, VIEW, OTHER, FULL),
    ))
    base = original(p, **{RAW: "FULL_REBUILD", STAGE: "REUSE", OTHER_RAW: "FULL_REBUILD",
                         VIEW: "REUSE", FULL: "FULL_REBUILD"})
    s = bind(p, g, base, deletes=(BASE, OTHER, BIZ))
    actual = s.effective_decisions_by_key
    self.assertEqual(actual[RAW], "FULL_REBUILD")
    self.assertEqual(actual[STAGE], "FULL_REBUILD")
    self.assertEqual(actual[BASE], "FULL_REBUILD")
    self.assertEqual(actual[HIST], "INCREMENTAL_EXECUTE")
    for key in (OTHER_RAW, OTHER, OTHER_HIST, BIZ, FACT, VIEW, FULL):
      self.assertEqual(actual[key], base.decisions_by_key[key])
    self.assertEqual(s.merge_delete_dataset_keys, (OTHER, BIZ))

  def test_rebuild_view_chain_stops_at_materialized_consumers(self):
    direct, child = "bizcore.direct_view", "serving.child_view"
    g = graph(extra_nodes=(Node(direct, "view", "full"), Node(child, "view", "full")),
              extra_edges=(Edge(BIZ, direct, "lineage"), Edge(direct, child, "lineage")))
    p = initial(g, bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(
      BIZ, direct, child, FACT, VIEW, roots=(child, VIEW),
    ))
    s = bind(p, g, original(p, **{direct: "REUSE", child: "REUSE", VIEW: "REUSE"}))
    self.assertEqual(s.recreate_view_dataset_keys, (direct, child))
    self.assertEqual(s.effective_decisions_by_key[direct], "FULL_REBUILD")
    self.assertEqual(s.effective_decisions_by_key[child], "FULL_REBUILD")
    self.assertEqual(s.effective_decisions_by_key[VIEW], "REUSE")
    self.assertEqual(s.dependent_views_outside_scope, ())

  def test_history_reset_never_becomes_generic_full_rebuild(self):
    g = graph()
    resolution = execution_resolution(RAW, STAGE, BASE, HIST, roots=(BASE,))
    preserve = initial(g, source_dataset_ids=(1,), execution_scope_resolution=resolution)
    reset = initial(g, source_dataset_ids=(1,), reset_history_dataset_keys=(HIST,),
                    execution_scope_resolution=resolution)
    before = bind(preserve, g)
    after = bind(reset, g)
    self.assertEqual(before.effective_dataset_decisions, after.effective_dataset_decisions)
    self.assertEqual(after.effective_decisions_by_key[HIST], "INCREMENTAL_EXECUTE")
    self.assertNotEqual(before.fingerprint, after.fingerprint)
    self.assertEqual(reset.plan.history_reset_dataset_keys, (HIST,))

  def test_history_reset_reports_dependent_views_without_expanding_scope(self):
    view = "serving.history_view"
    g = graph(extra_nodes=(Node(view, "view", "full"),),
              extra_edges=(Edge(HIST, view, "lineage"),))
    narrow = execution_resolution(RAW, STAGE, BASE, HIST, roots=(BASE,))
    preserve = initial(g, source_dataset_ids=(1,), execution_scope_resolution=narrow)
    reset = initial(g, source_dataset_ids=(1,), reset_history_dataset_keys=(HIST,),
                    execution_scope_resolution=narrow)
    self.assertNotIn(view, bind(preserve, g).dependent_views_outside_scope)
    self.assertIn(view, bind(reset, g).dependent_views_outside_scope)
    self.assertNotIn(view, bind(reset, g).effective_decisions_by_key)

    wide = execution_resolution(RAW, STAGE, BASE, HIST, view, roots=(view,))
    reset_wide = initial(g, source_dataset_ids=(1,), reset_history_dataset_keys=(HIST,),
                         execution_scope_resolution=wide)
    # This is the execution mapping only: the separate semantic consumer
    # review remains mandatory and may prevent confirmation.
    selected = bind(reset_wide, g, original(reset_wide, **{view: "REUSE"}))
    self.assertIn(view, selected.recreate_view_dataset_keys)
    self.assertEqual(selected.effective_decisions_by_key[view], "FULL_REBUILD")
    self.assertEqual(selected.effective_decisions_by_key[HIST], "INCREMENTAL_EXECUTE")

  def test_configured_persisted_input_may_not_be_reused_instead_of_processed(self):
    g = graph()
    p = initial(g, bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(
      BASE, BIZ, roots=(BIZ,),
    ))
    with self.assertRaisesRegex(ControlledRebuildExecutionSelectionError, "reuse decision"):
      bind(p, g, original(p, **{BASE: "REUSE"}))

  def test_configured_incremental_table_must_not_silently_run_impact_full_rebuild_on_delta(self):
    g = graph()
    p = initial(g, bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(
      RAW, STAGE, BASE, HIST, BIZ, roots=(BIZ,),
    ))
    with self.assertRaisesRegex(ControlledRebuildExecutionSelectionError, "unselected FULL_REBUILD"):
      bind(p, g, original(p, **{BASE: "FULL_REBUILD"}))
    f = ReviewFixture(selection={"bizcore_dataset_keys": (BIZ,), "execution_scope_resolution":
                                execution_resolution(BASE, BIZ, roots=(BIZ,))})
    f.context.execution_impact_plan.items[0].decision = "FULL_REBUILD"
    review = f.review()
    self.assertFalse(review.can_confirm)
    issue, = review.issues
    self.assertEqual(issue.code, "REBUILD_EXECUTION_SELECTION_INVALID")
    self.assertIn(BASE, issue.detail)

  def test_stale_graph_order_and_non_executable_impact_not_accepted(self):
    g = graph()
    p = initial(g, bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(
      BASE, BIZ, roots=(BIZ,),
    ))
    with self.assertRaisesRegex(ControlledRebuildExecutionSelectionError, "graph changed"):
      bind(p, graph(extra_edges=(Edge(BASE, FACT, "lineage"),)))
    with self.assertRaisesRegex(ControlledRebuildExecutionSelectionError, "execution order"):
      bind(p, g, ExecutionImpactSelection("e"*64, ((BIZ, "INCREMENTAL_EXECUTE"), (BASE, "INCREMENTAL_EXECUTE"))))
    with self.assertRaisesRegex(ControlledRebuildExecutionSelectionError, "original executable"):
      bind(p, g, {"BLOCKED": BIZ})
    with self.assertRaisesRegex(ControlledRebuildExecutionSelectionError, "operational"):
      bind(identity(g, changed_dataset_keys=(BIZ,)), g, original(p))

  def test_invalid_merge_delete_scope_is_rejected(self):
    g = graph()
    p = initial(g, bizcore_dataset_keys=(BIZ,))
    for keys in ((BASE,), (BIZ, BIZ), BIZ):
      with self.subTest(keys=keys), self.assertRaises(ControlledRebuildExecutionSelectionError):
        bind(p, g, deletes=keys)
    with self.assertRaises(ControlledRebuildExecutionSelectionError):
      bind(p, g, original(p, **{BIZ: "FULL_REBUILD"}), deletes=(BIZ,))

  def test_view_cannot_be_recreated_before_the_table_it_depends_on(self):
    g = graph(extra_edges=(Edge(BIZ, VIEW, "lineage"),))
    p = initial(g, bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(
      VIEW, BIZ, roots=(VIEW,),
    ))
    with self.assertRaisesRegex(ControlledRebuildExecutionSelectionError, "ordered before"):
      bind(p, g, original(p, **{VIEW: "REUSE"}))

  def test_binding_detects_changed_original_decisions_even_when_effective_decisions_match(self):
    g = graph()
    p = initial(g, bizcore_dataset_keys=(BIZ,))
    before = original(p)
    s = bind(p, g, before, deletes=(BIZ,))
    self.assertEqual(require_current_rebuild_execution_selection(
      s, proposal=p, graph=g, original_selection=before, original_merge_delete_dataset_keys=(BIZ,),
    ), s)
    new = original(p, **{BIZ: "FULL_REBUILD"})
    after = bind(p, g, new)
    self.assertEqual(s.effective_dataset_decisions, after.effective_dataset_decisions)
    self.assertNotEqual(s.fingerprint, after.fingerprint)
    with self.assertRaisesRegex(ControlledRebuildExecutionSelectionError, "selection changed"):
      require_current_rebuild_execution_selection(
        s, proposal=p, graph=g, original_selection=new, original_merge_delete_dataset_keys=(),
      )

  def test_review_binds_effective_execution_decisions_and_merge_delete_scope(self):
    f = ReviewFixture()
    f.preview.merge_delete_dataset_keys = (BIZ,)
    review = f.review()
    self.assertTrue(review.can_confirm)
    self.assertEqual(review.execution_selection.effective_dataset_decisions, ((BIZ, "FULL_REBUILD"),))
    self.assertEqual(review.execution_selection.merge_delete_dataset_keys, ())
    self.assertEqual(review.to_dict()["execution_selection"], review.execution_selection.to_dict())
    f.preview.merge_delete_dataset_keys = ()
    self.assertNotEqual(review.fingerprint, f.review().fingerprint)
    f.context.execution_impact_plan.items[0].decision = "FULL_REBUILD"
    self.assertNotEqual(review.fingerprint, f.review().fingerprint)


def test_existing_executor_consumes_bound_effective_decisions():
  """The operational binding uses the original executor's decision vocabulary."""
  from types import SimpleNamespace
  from unittest.mock import Mock
  from metadata.execution.executor import execute_plan, ExecutionPlan, ExecutionStep, ExecutionPolicy

  g = graph()
  p = initial(g, bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(
    BASE, BIZ, roots=(BIZ,),
  ))
  selection = bind(p, g, deletes=(BASE, BIZ))
  targets = [SimpleNamespace(id=1), SimpleNamespace(id=2)]
  plan = ExecutionPlan(batch_run_id="batch", steps=[
    ExecutionStep(dataset_id=1, dataset_key=BASE, upstream_keys=()),
    ExecutionStep(dataset_id=2, dataset_key=BIZ, upstream_keys=(BASE,)),
  ])
  calls = []
  def run_dataset(**kwargs):
    key = BASE if kwargs["target_dataset"] is targets[0] else BIZ
    calls.append((key, kwargs["impact_decision"]))
    return {"dataset": key, "status": "success"}
  results, had_error = execute_plan(
    plan=plan, execution_order=targets, policy=ExecutionPolicy(continue_on_error=False, max_retries=0),
    execute=True, root_td=targets[1], root_load_run_id="load", root_load_plan=None,
    run_dataset_fn=run_dataset, logger=Mock(),
    impact_decisions=selection.effective_decisions_by_key,
  )
  assert not had_error
  assert calls == [(BASE, "INCREMENTAL_EXECUTE"), (BIZ, "FULL_REBUILD")]
  assert [r["impact_decision"] for r in results] == ["INCREMENTAL_EXECUTE", "FULL_REBUILD"]


def test_existing_executor_blocks_dependents_after_raw_failure_with_effective_selection():
  from types import SimpleNamespace
  from unittest.mock import Mock
  from metadata.execution.executor import execute_plan, ExecutionPlan, ExecutionStep, ExecutionPolicy

  g = graph()
  p = initial(g, source_dataset_ids=(1,), execution_scope_resolution=execution_resolution(
    RAW, STAGE, BASE, HIST, OTHER_RAW, OTHER, OTHER_HIST, roots=(BASE, OTHER),
  ))
  selection = bind(p, g, original(p, **{RAW: "FULL_REBUILD", STAGE: "REUSE", OTHER_RAW: "FULL_REBUILD"}))
  keys = (RAW, STAGE, BASE, HIST, OTHER_RAW, OTHER, OTHER_HIST)
  targets = [SimpleNamespace(id=i) for i in range(1, len(keys)+1)]
  parents = ((), (RAW,), (STAGE,), (BASE,), (), (OTHER_RAW,), (OTHER,))
  plan = ExecutionPlan(batch_run_id="batch", steps=[
    ExecutionStep(dataset_id=td.id, dataset_key=key, upstream_keys=upstream)
    for td, key, upstream in zip(targets, keys, parents)
  ])
  calls = []
  def run_dataset(**kwargs):
    key = keys[kwargs["target_dataset"].id-1]
    calls.append(key)
    return {"dataset": key, "status": "error" if key == RAW else "success"}
  results, had_error = execute_plan(
    plan=plan, execution_order=targets, policy=ExecutionPolicy(continue_on_error=True, max_retries=0),
    execute=True, root_td=targets[2], root_load_run_id="load", root_load_plan=None,
    run_dataset_fn=run_dataset, logger=Mock(),
    impact_decisions=selection.effective_decisions_by_key,
  )
  assert had_error
  assert calls == [RAW, OTHER_RAW, OTHER, OTHER_HIST]
  by_key = {row["dataset"]: row for row in results}
  assert all(by_key[key]["status_reason"] == "blocked_by_dependency" for key in (STAGE, BASE, HIST))
