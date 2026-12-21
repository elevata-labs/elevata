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

from dataclasses import dataclass, replace
from types import SimpleNamespace
import unittest

from metadata.architecture.controlled_rebuild_policy import _propose_assessed_identity_rebuild
from metadata.architecture.controlled_rebuild_execution_selection import build_controlled_rebuild_execution_selection
from metadata.architecture.execution_impact import ExecutionImpactEvidenceReference
from metadata.architecture.identity_rebuild_execution import (
  authorize_identity_report, build_identity_base_selection, parse_identity_rebuild_confirmation,
  narrow_identity_execution_scope,
)
from metadata.architecture.migration_plan import MigrationAction
from tests.test_controlled_rebuild_policy import (
  RAW, STAGE, BASE, HIST, BIZ, VIEW, OTHER, graph, csv_states,
  change_columns, report_for, assess,
)


class IdentityExecutionTests(unittest.TestCase):
  def fixture(self, *, resets=(HIST,), extra_actions=(), order=None, semantic_changes=False, calendar_changes=()):
    g = graph()
    old, new = csv_states(g)
    for key in (RAW, STAGE):
      old = change_columns(old, key, old.datasets_by_key[BASE].column_states[:2])
      new = change_columns(new, key, new.datasets_by_key[BASE].column_states[:2])
    report = report_for(old, new, extra_actions=(
      MigrationAction("UPDATE_COLUMN_CONTRACT", "METADATA_ONLY", RAW, column_name="ean"),
      MigrationAction("UPDATE_COLUMN_CONTRACT", "METADATA_ONLY", RAW, column_name="internal_id"),
      MigrationAction("REBUILD_DATASET", "CREATE_OR_REPLACE_VIEW", STAGE),
      *extra_actions,
    ))
    if semantic_changes:
      old = replace(old, semantic_contract=({"kind": "grain", "dataset": OTHER, "name": "Previous"},))
      new = replace(new, semantic_contract=({"kind": "grain", "dataset": OTHER, "name": "Current"},))
      report = replace(report, previous_semantic_fingerprint=old.semantic_fingerprint,
                       current_semantic_fingerprint=new.semantic_fingerprint,
                       semantic_has_changes=True, calendar_changes=calendar_changes)
    order = order or (RAW, STAGE, BASE, HIST, BIZ, VIEW)
    resolution = SimpleNamespace(
      root_dataset_keys=order, execution_dataset_keys=order, dependency_mode="with_dependencies",
    )
    policy_proposal = _propose_assessed_identity_rebuild(
      graph=g, assessment=assess(g, old, new, report), changed_dataset_keys=(BASE, HIST),
      reset_history_dataset_keys=resets, profile_name="dev", target_system_short="pgdwh",
      scope_key="all", execution_scope_resolution=resolution,
    )
    items = tuple(SimpleNamespace(
      dataset_key=key,
      decision="INCREMENTAL_EXECUTE" if key == OTHER else "BLOCKED",
      reason_codes=("POLICY_BLOCKED",) if key in {RAW, STAGE, BASE, HIST} else ("UPSTREAM_BLOCKED",),
      evidence=(),
    ) for key in order)
    impact = SimpleNamespace(
      items=items, plan_fingerprint="e" * 64, architecture_fingerprint=new.fingerprint,
      baseline_fingerprint=old.fingerprint, report_fingerprint=report.report_fingerprint,
    )
    return g, report, policy_proposal, impact

  def test_products_complete_execution_includes_related_raw_stage_and_six_blockers(self):
    g, report, p, impact = self.fixture()
    auth = authorize_identity_report(graph=g, policy_proposal=p, report=report)
    self.assertEqual(len(auth.covered_columns), 6)
    self.assertEqual(set(auth.related_change_dataset_keys), {RAW, STAGE, BASE, HIST})
    self.assertEqual(len(report.column_changes), 10)
    self.assertEqual(len(report.policy_decisions), 9)
    self.assertTrue(report.is_blocked)
    proposal = p.rebuild_proposal
    self.assertEqual(proposal.review_requirements, ())
    selection = build_identity_base_selection(authorization=auth, proposal=proposal, impact_plan=impact, graph=g)
    result = build_controlled_rebuild_execution_selection(
      proposal=proposal, graph=g, original_selection=selection, original_merge_delete_dataset_keys=(),
    )
    self.assertEqual(result.effective_dataset_decisions, (
      (RAW, "FULL_REBUILD"), (STAGE, "FULL_REBUILD"), (BASE, "FULL_REBUILD"),
      (HIST, "INCREMENTAL_EXECUTE"), (BIZ, "FULL_REBUILD"), (VIEW, "FULL_REBUILD"),
    ))
    self.assertEqual(proposal.plan.history_reset_dataset_keys, (HIST,))
    self.assertTrue(all(i.decision == "BLOCKED" for i in impact.items if i.dataset_key != OTHER))

  def test_products_rebuild_is_available_with_a_pending_noncalendar_semantic_change(self):
    # The current products report has precisely these six blocked decisions,
    # four lower-layer column changes, and a separate changed semantic digest.
    g, report, p, impact = self.fixture(semantic_changes=True)
    self.assertTrue(report.semantic_has_changes)
    self.assertNotEqual(report.previous_semantic_fingerprint, report.current_semantic_fingerprint)
    self.assertFalse(report.calendar_changes)
    self.assertEqual(len(report.column_changes), 10)
    self.assertEqual(len(report.policy_decisions), 9)
    auth = authorize_identity_report(graph=g, policy_proposal=p, report=report)
    self.assertTrue(auth.semantic_review_pending)
    self.assertTrue(auth.to_dict()["semantic_review_pending"])
    self.assertEqual(len(auth.covered_columns), 6)
    selection = build_identity_base_selection(
      authorization=auth, proposal=p.rebuild_proposal, impact_plan=impact, graph=g,
    )
    self.assertEqual(selection.decisions_by_key[BASE], "FULL_REBUILD")
    self.assertEqual(selection.decisions_by_key[HIST], "INCREMENTAL_EXECUTE")
    self.assertNotIn(OTHER, selection.decisions_by_key)
    self.assertTrue(report.is_blocked)  # Normal approval gate is untouched.

  def test_calendar_changes_are_not_implicitly_authorized(self):
    g, report, p, _ = self.fixture(semantic_changes=True, calendar_changes=(
      {"dataset_key": OTHER, "calendar_key": "calendar", "change_type": "CHANGED"},
    ))
    with self.assertRaisesRegex(ValueError, "Calendar changes"):
      authorize_identity_report(graph=g, policy_proposal=p, report=report)

  def test_requires_exact_history_reset(self):
    g, report, p, _ = self.fixture(resets=())
    with self.assertRaises(ValueError):
      authorize_identity_report(graph=g, policy_proposal=p, report=report)

  def test_scope_must_cover_all_affected_consumers(self):
    with self.assertRaisesRegex(ValueError, "every affected"):
      self.fixture(order=(RAW, STAGE, BASE, HIST, OTHER))

  def test_unrelated_change_is_not_authorized(self):
    g, report, p, _ = self.fixture(extra_actions=(
      MigrationAction("REBUILD_DATASET", "CREATE_OR_REPLACE_VIEW", OTHER),
    ))
    with self.assertRaisesRegex(ValueError, "unrelated"):
      authorize_identity_report(graph=g, policy_proposal=p, report=report)

  def test_unrelated_execution_block_stays_blocked(self):
    g, report, p, impact = self.fixture()
    auth = authorize_identity_report(graph=g, policy_proposal=p, report=report)
    impact.items += (SimpleNamespace(dataset_key=OTHER, decision="BLOCKED", reason_codes=("POLICY_BLOCKED",), evidence=()),)
    with self.assertRaisesRegex(ValueError, "impact binding changed"):
      build_identity_base_selection(authorization=auth, proposal=p.rebuild_proposal, impact_plan=impact, graph=g)

  def test_missing_nonapproval_evidence_stays_blocked(self):
    g, report, p, impact = self.fixture()
    auth = authorize_identity_report(graph=g, policy_proposal=p, report=report)
    impact.items[2].evidence = (ExecutionImpactEvidenceReference(
      evidence_type="physical_state", evidence_key=BASE,
      status="unavailable", required=True, message="Missing evidence",
    ),)
    with self.assertRaisesRegex(ValueError, "cannot resolve"):
      build_identity_base_selection(authorization=auth, proposal=p.rebuild_proposal, impact_plan=impact, graph=g)

  def test_confirmation_requires_exact_reset_and_explicit_rebuild(self):
    class Values(dict):
      def getlist(self, key):
        return self.get(key, [])
    values = Values(
      identity_rebuild=["1"], identity_rebuild_confirmed=["1"],
      identity_review_fingerprint=["e" * 64], identity_root=[BASE, HIST],
      identity_reset_history=[HIST], identity_confirm_reset=[HIST],
    )
    self.assertEqual(parse_identity_rebuild_confirmation(values).confirmed_history_reset_dataset_keys, (HIST,))
    values["identity_confirm_reset"] = []
    with self.assertRaisesRegex(ValueError, "exact affected history"):
      parse_identity_rebuild_confirmation(values)
    values["identity_confirm_reset"] = [HIST]
    values["identity_rebuild_confirmed"] = []
    with self.assertRaises(ValueError):
      parse_identity_rebuild_confirmation(values)


@dataclass(frozen=True)
class ScopeOrder:
  roots: tuple[str, ...]
  execution_order: tuple[str, ...]
  dependency_mode: str = "with_dependencies"

  @property
  def root_dataset_keys(self):
    return self.roots

  @property
  def execution_dataset_keys(self):
    return self.execution_order


class IdentityScopedExecutionTests(unittest.TestCase):
  def test_all_datasets_repairs_only_products_and_required_inputs(self):
    from metadata.architecture.controlled_rebuild_scope import ControlledRebuildGraph, RebuildDatasetNode
    g = graph()
    # The real products case has no downstream consumers. Model the broad
    # 60-dataset scope (4 repair steps plus 56 unrelated datasets).
    g = ControlledRebuildGraph(
      nodes=g.nodes + tuple(RebuildDatasetNode(f"bizcore.other_{i}", "table", "full") for i in range(53)),
      edges=tuple(e for e in g.edges if e.kind != "reference"),
    )
    order = (OTHER, RAW, STAGE, BASE, HIST, BIZ, VIEW) + tuple(f"bizcore.other_{i}" for i in range(53))
    selected = ScopeOrder(order, order)
    narrowed = narrow_identity_execution_scope(graph=g, changed_dataset_keys=(BASE, HIST), selected_resolution=selected)
    self.assertEqual(len(selected.execution_dataset_keys), 60)
    self.assertEqual(narrowed.execution_dataset_keys, (RAW, STAGE, BASE, HIST))
    self.assertEqual(narrowed.root_dataset_keys, tuple(sorted((BASE, HIST))))
    self.assertEqual(len(selected.execution_order), 60)  # Original scope is untouched.

  def test_downstream_consumers_and_prerequisites_are_not_omitted(self):
    order = (RAW, STAGE, BASE, HIST, OTHER, BIZ, VIEW)
    result = narrow_identity_execution_scope(
      graph=graph(), changed_dataset_keys=(BASE,), selected_resolution=ScopeOrder(order, order),
    )
    self.assertEqual(result.execution_dataset_keys, (RAW, STAGE, BASE, HIST, BIZ, VIEW))
    self.assertEqual(set(result.root_dataset_keys), {BASE, HIST, BIZ, VIEW})

  def test_outside_selected_scope_requires_review_not_silent_expansion(self):
    order = (RAW, STAGE, BASE, HIST)
    with self.assertRaisesRegex(ValueError, "every affected dataset"):
      narrow_identity_execution_scope(
        graph=graph(), changed_dataset_keys=(BASE,), selected_resolution=ScopeOrder(order, order),
      )

  def test_required_upstream_base_companion_is_included_without_reset(self):
    from metadata.architecture.controlled_rebuild_scope import (
      ControlledRebuildGraph, RebuildDatasetNode, RebuildDependencyEdge, identity_execution_dataset_keys,
    )
    g = graph()
    upstream = "rawcore.required_parent"
    companion = upstream + "_hist"
    g = ControlledRebuildGraph(
      nodes=g.nodes + (RebuildDatasetNode(upstream, "table", "full", historize=True),
                       RebuildDatasetNode(companion, "table", "historize")),
      edges=g.edges + (RebuildDependencyEdge(upstream, companion, "history"),
                       RebuildDependencyEdge(upstream, BASE, "reference")),
    )
    required = identity_execution_dataset_keys(g, changed_dataset_keys=(BASE,))
    self.assertIn(upstream, required)
    self.assertIn(companion, required)
    self.assertNotIn(OTHER, required)
    from metadata.architecture.controlled_rebuild_planning import propose_identity_rebuild
    order = (RAW, STAGE, upstream, companion, BASE, HIST, BIZ, VIEW)
    proposal = propose_identity_rebuild(
      g, profile_name="dev", target_system_short="pgdwh", scope_key="all",
      architecture_fingerprint="a"*64, baseline_fingerprint="b"*64, report_fingerprint="c"*64,
      changed_dataset_keys=(BASE,), reset_history_dataset_keys=(HIST,),
      execution_scope_resolution=ScopeOrder((BASE, HIST, BIZ, VIEW), order),
    )
    self.assertEqual(proposal.plan.history_reset_dataset_keys, (HIST,))
    self.assertEqual({a.dataset_key: a.kind for a in proposal.plan.actions}[companion], "PRESERVE_HISTORY")

  def test_planner_rejects_an_expanded_execution_even_if_reviewed_scope_is_all(self):
    with self.assertRaisesRegex(ValueError, "unrelated datasets"):
      IdentityExecutionTests().fixture(order=(RAW, STAGE, BASE, HIST, BIZ, VIEW, OTHER))
