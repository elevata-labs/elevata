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

from metadata.architecture.controlled_rebuild_policy import (
  _assess_report, _propose_assessed_identity_rebuild,
  assess_identity_rebuild_policy, propose_policy_identity_rebuild,
)
from metadata.architecture.controlled_rebuild_scope import (
  ControlledRebuildGraph, RebuildDatasetNode as Node,
  RebuildDependencyEdge as Edge, RebuildSourceInput as Source,
)
from metadata.architecture.diff import diff_architecture_states, column_reconciliation_reason
from metadata.architecture.migration_plan import MigrationAction
from metadata.architecture.policy_decisions import evaluate_migration_policy_decisions
from metadata.architecture.report import (
  ArchitectureChangeReport, ArchitectureReportScope, ArchitectureReportSummary,
)
from metadata.architecture.state import ArchitectureState, ColumnState, DatasetState
from metadata.materialization.policy import MaterializationPolicy


RAW = "raw.raw_csv_products"
STAGE = "stage.stg_csv_products"
BASE = "rawcore.rc_csv_products"
HIST = BASE + "_hist"
BIZ = "bizcore.bc_products"
VIEW = "serving.v_products"
OTHER = "bizcore.bc_other"


def policy():
  return MaterializationPolicy(
    sync_schema_shorts={"rawcore", "bizcore"}, allow_auto_drop_columns=False,
    allow_type_alter=False,
  )


def graph():
  return ControlledRebuildGraph(
    nodes=(
      Node(RAW, "table", "full", source_inputs=(Source(1, False),)),
      Node(STAGE, "view", "full"),
      Node(BASE, "table", "full", historize=True),
      Node(HIST, "table", "historize"),
      Node(BIZ, "table", "merge"),
      Node(VIEW, "view", "full"),
      Node(OTHER, "table", "full"),
    ),
    edges=(
      Edge(RAW, STAGE, "lineage"), Edge(STAGE, BASE, "lineage"),
      Edge(BASE, HIST, "history"), Edge(BASE, BIZ, "reference"),
      Edge(BIZ, VIEW, "lineage"),
    ),
  )


def col(name, *, role="", expression=None, datatype="STRING", **overrides):
  return ColumnState(**(dict(
    column_name=name, datatype=datatype, nullable=True, active=True,
    is_system_managed=True, system_role=role, surrogate_expression=expression,
  ) | overrides))


def state(g, changes=None):
  changes = changes or {}
  return ArchitectureState(tuple(
    DatasetState(
      dataset_key=node.dataset_key, schema_short_name=node.layer,
      dataset_name=node.dataset_key.split(".", 1)[1],
      materialization_type=node.materialization_type,
      incremental_strategy=node.incremental_strategy, historize=node.historize,
      is_hist=node.is_history, active=True,
      column_states=tuple(changes.get(node.dataset_key, (col("id"),))),
    )
    for node in g.nodes
  ))


def csv_states(g):
  # Role and expression changes from the products PK correction. The
  # unchanged physical columns are deliberately retained on base and history.
  ean, internal = col("ean", datatype="BIGINT"), col("internal_id", role="business_key", datatype="INTEGER")
  key = col("rc_csv_products_key", role="surrogate_key", expression="HASH256(internal_id)")
  row_hash = col("row_hash", role="row_hash", expression="HASH256(ean,payload)")
  new_ean = replace(ean, system_role="business_key")
  new_internal = replace(internal, system_role="")
  new_key = replace(key, surrogate_expression="HASH256(ean)")
  new_hash = replace(row_hash, surrogate_expression="HASH256(internal_id,payload)")
  old = state(g, {BASE: (ean, internal, key, row_hash), HIST: (ean, internal)})
  new = state(g, {BASE: (new_ean, new_internal, new_key, new_hash), HIST: (new_ean, new_internal)})
  return old, new


def report_for(old, new, extra_actions=()):
  """Pure report fixture using the production diff and policy evaluator."""
  diff = diff_architecture_states(old, new)
  actions = tuple(
    MigrationAction("RECONCILE_COLUMN", "MANUAL_RECONCILIATION", change.dataset_key,
                    column_name=change.column_name, reason=reason)
    for change in diff.column_changes if (reason := column_reconciliation_reason(change))
  ) + tuple(extra_actions)
  decisions = evaluate_migration_policy_decisions(actions=actions, policy=policy())
  return ArchitectureChangeReport(
    scope=ArchitectureReportScope("all", tuple(sorted(new.datasets_by_key))),
    previous_fingerprint=old.fingerprint, current_fingerprint=new.fingerprint,
    has_changes=diff.has_changes(), dataset_changes=diff.dataset_changes,
    column_changes=diff.column_changes, migration_actions=actions, policy_decisions=decisions,
    summary=ArchitectureReportSummary(
      len(diff.dataset_changes), len(diff.column_changes), len(actions), len(decisions),
      sum(item.is_blocking for item in decisions),
    ),
  )


def assess(g, old, new, report=None):
  return _assess_report(graph=g, report=report or report_for(old, new),
                        previous_state=old, current_state=new)


def propose(g, assessment, *, selected=(BASE,), resets=()):
  return _propose_assessed_identity_rebuild(
    graph=g, assessment=assessment, changed_dataset_keys=selected,
    reset_history_dataset_keys=resets, profile_name="dev", target_system_short="pgdwh",
    scope_key="all",
  )


def change_columns(s, dataset_key, columns):
  return replace(s, datasets=tuple(
    replace(ds, column_states=tuple(columns)) if ds.dataset_key == dataset_key else ds
    for ds in s.datasets
  ))


class ControlledRebuildPolicyTests(unittest.TestCase):
  def test_products_six_blockers_bind_exact_report_and_require_explicit_history_reset(self):
    g = graph()
    old, new = csv_states(g)
    report = report_for(old, new)
    assessment = assess(g, old, new, report)
    self.assertTrue(report.is_blocked)
    self.assertEqual(len(assessment.findings), 6)
    self.assertEqual(assessment.candidate_root_dataset_keys, (BASE, HIST))
    self.assertEqual({f.reason_code for f in assessment.findings},
                     {"KNOWN_IDENTITY_CONTRACT_CHANGE", "IDENTITY_ROW_HASH_CHANGE"})

    proposed = propose(g, assessment)
    self.assertEqual(proposed.rebuild_candidate_decision_indexes, tuple(range(6)))
    self.assertEqual(proposed.remaining_scope_blocker_indexes, ())
    self.assertEqual(proposed.rebuild_proposal.plan.report_fingerprint, report.report_fingerprint)
    self.assertEqual(proposed.rebuild_proposal.plan.root_dataset_keys, (BASE, HIST))
    self.assertEqual(proposed.rebuild_proposal.plan.history_reset_dataset_keys, ())
    self.assertIn("HISTORY_RESET_REQUIRED", {
      item.code for item in proposed.rebuild_proposal.review_requirements
    })
    reset = propose(g, assessment, resets=(HIST,))
    self.assertEqual(reset.rebuild_proposal.plan.history_reset_dataset_keys, (HIST,))
    self.assertNotEqual(proposed.fingerprint, reset.fingerprint)
    self.assertTrue(report.is_blocked)

  def test_normal_migration_actions_remain_bound_to_report_but_are_not_exemptions(self):
    g = graph()
    old, new = csv_states(g)
    extras = (
      MigrationAction("UPDATE_COLUMN_CONTRACT", "METADATA_ONLY", RAW, column_name="ean"),
      MigrationAction("REBUILD_DATASET", "CREATE_OR_REPLACE_VIEW", STAGE),
    )
    report = report_for(old, new, extras)
    assessment = assess(g, old, new, report)
    proposed = propose(g, assessment)
    self.assertEqual(len(report.policy_decisions), 8)
    self.assertEqual(proposed.rebuild_candidate_decision_indexes, tuple(range(6)))
    self.assertEqual(proposed.rebuild_proposal.plan.report_fingerprint, report.report_fingerprint)
    self.assertTrue(report.is_blocked)

  def test_unknown_legacy_evidence_is_never_an_identity_rebuild_candidate(self):
    g = graph()
    old = state(g, {BASE: (col("id", role="business_key",
                              unknown_contract_fields=("surrogate_expression",)),)})
    new = state(g, {BASE: (col("id", role=""),)})
    assessment = assess(g, old, new)
    self.assertEqual(assessment.candidate_root_dataset_keys, ())
    self.assertEqual(assessment.findings[0].reason_code, "UNKNOWN_COLUMN_CONTRACT")
    with self.assertRaises(ValueError):
      propose(g, assessment)

  def test_standalone_row_hash_and_nonidentity_expression_remain_manual(self):
    g = graph()
    for role, name in (("row_hash", "row_hash"), ("", "value")):
      with self.subTest(role=role):
        old = state(g, {BASE: (col(name, role=role, expression="old"),)})
        new = state(g, {BASE: (col(name, role=role, expression="new"),)})
        assessment = assess(g, old, new)
        self.assertEqual(assessment.candidate_root_dataset_keys, ())
        self.assertEqual(assessment.findings[0].disposition, "MANUAL_RECONCILIATION")

  def test_mixed_reconciliation_does_not_remove_other_blocker(self):
    g = graph()
    old, new = csv_states(g)
    old = change_columns(old, BASE, (*old.datasets_by_key[BASE].column_states, col("payload", expression="old")))
    new = change_columns(new, BASE, (*new.datasets_by_key[BASE].column_states, col("payload", expression="new")))
    assessment = assess(g, old, new)
    proposed = propose(g, assessment, resets=(HIST,))
    manual = tuple(f.decision_index for f in assessment.findings
                   if f.column_name == "payload")
    self.assertEqual(len(manual), 1)
    self.assertEqual(proposed.remaining_scope_blocker_indexes, manual)
    self.assertNotIn(manual[0], proposed.rebuild_candidate_decision_indexes)

  def test_nonidentity_drop_block_is_never_a_rebuild_candidate(self):
    g = graph()
    old, new = csv_states(g)
    extra = MigrationAction("DROP_COLUMN", "ALTER_TABLE", BASE, column_name="retired")
    assessment = assess(g, old, new, report_for(old, new, (extra,)))
    proposed = propose(g, assessment)
    self.assertEqual(assessment.findings[-1].reason_code, "OTHER_POLICY_BLOCK")
    self.assertEqual(proposed.remaining_scope_blocker_indexes, (6,))

  def test_unrelated_candidate_and_manual_blockers_stay_outside_selected_scope(self):
    g = graph()
    old, new = csv_states(g)
    old = change_columns(old, OTHER, (col("id", role="business_key"), col("payload", expression="old")))
    new = change_columns(new, OTHER, (col("id"), col("payload", expression="new")))
    assessment = assess(g, old, new)
    self.assertIn(OTHER, assessment.candidate_root_dataset_keys)
    proposed = propose(g, assessment)
    self.assertNotIn(OTHER, proposed.rebuild_proposal.plan.scope_dataset_keys)
    self.assertEqual(len(proposed.outside_scope_blocker_indexes), 2)
    self.assertEqual(proposed.remaining_scope_blocker_indexes, ())

  def test_downstream_independent_identity_is_an_explicit_root(self):
    g = graph()
    old, new = csv_states(g)
    old = change_columns(old, BIZ, (col("id", role="business_key"),))
    new = change_columns(new, BIZ, (col("id"),))
    proposed = propose(g, assess(g, old, new))
    self.assertEqual(set(proposed.rebuild_proposal.plan.root_dataset_keys), {BASE, HIST, BIZ})
    self.assertEqual(len(proposed.rebuild_candidate_decision_indexes), 7)

  def test_downstream_reference_change_is_related_not_an_independent_identity_reset(self):
    g = graph()
    old, new = csv_states(g)
    old = change_columns(old, BIZ, (col("fk", role="foreign_key", expression="HASH256(old)"),))
    new = change_columns(new, BIZ, (col("fk", role="foreign_key", expression="HASH256(new)"),))
    assessment = assess(g, old, new)
    finding, = [f for f in assessment.findings if f.dataset_key == BIZ]
    self.assertEqual(finding.disposition, "RELATED_REBUILD")
    self.assertNotIn(BIZ, assessment.candidate_root_dataset_keys)
    proposed = propose(g, assessment)
    self.assertIn(finding.decision_index, proposed.rebuild_candidate_decision_indexes)
    standalone_old = state(g, {BIZ: old.datasets_by_key[BIZ].column_states})
    standalone_new = state(g, {BIZ: new.datasets_by_key[BIZ].column_states})
    self.assertEqual(assess(g, standalone_old, standalone_new).candidate_root_dataset_keys, ())

  def test_view_identity_change_requires_a_covered_managed_identity_root(self):
    g = graph()
    old, new = csv_states(g)
    old = change_columns(old, VIEW, (col("id", role="business_key"),))
    new = change_columns(new, VIEW, (col("id"),))
    assessment = assess(g, old, new)
    finding, = [f for f in assessment.findings if f.dataset_key == VIEW]
    self.assertEqual(finding.disposition, "RELATED_REBUILD")
    proposed = propose(g, assessment)
    self.assertIn(finding.decision_index, proposed.rebuild_candidate_decision_indexes)
    self.assertEqual(next(a.kind for a in proposed.rebuild_proposal.plan.actions
                          if a.dataset_key == VIEW), "RECREATE_VIEW")

  def test_physical_or_activation_changes_remain_manual(self):
    g = graph()
    before = col("id", role="business_key")
    for after in (
      replace(before, system_role="", datatype="INTEGER"),
      replace(before, system_role="", nullable=False),
      replace(before, active=False),
      col("new_id", role="business_key"),
    ):
      with self.subTest(after=after):
        old, new = state(g, {BASE: (before,)}), state(g, {BASE: (after,)})
        assessment = assess(g, old, new)
        self.assertTrue(assessment.findings)
        self.assertEqual(assessment.candidate_root_dataset_keys, ())
        self.assertTrue(all(f.disposition == "MANUAL_RECONCILIATION" for f in assessment.findings))

  def test_add_remove_and_expression_adoption_remain_manual(self):
    g = graph()
    before = col("id", role="surrogate_key")
    for before_cols, after_cols in (
      ((col("payload"),), (col("payload"), before)),
      ((col("payload"), before), (col("payload"),)),
      ((before,), (replace(before, surrogate_expression="HASH256(value)"),)),
    ):
      with self.subTest(after_cols=after_cols):
        assessment = assess(g, state(g, {BASE: before_cols}), state(g, {BASE: after_cols}))
        self.assertTrue(assessment.findings)
        self.assertEqual(assessment.candidate_root_dataset_keys, ())

  def test_scoped_report_stale_state_and_mismatched_policy_action_rejected(self):
    g = graph()
    old, new = csv_states(g)
    report = report_for(old, new)
    for bad in (
      replace(report, scope=replace(report.scope, mode="scoped")),
      replace(report, current_fingerprint="e" * 64),
      replace(report, policy_decisions=tuple(reversed(report.policy_decisions))),
    ):
      with self.subTest(report=bad), self.assertRaises(ValueError):
        assess(g, old, new, bad)

  def test_prerequisite_policy_block_cannot_be_consumed_as_part_of_rebuild(self):
    g = graph()
    old, new = csv_states(g)
    extra = MigrationAction("DROP_COLUMN", "ALTER_TABLE", STAGE, column_name="old")
    proposal = propose(g, assess(g, old, new, report_for(old, new, (extra,))))
    self.assertEqual(proposal.remaining_scope_blocker_indexes, (6,))

  def test_non_candidate_selection_and_different_graph_rejected(self):
    g = graph()
    old, new = csv_states(g)
    assessment = assess(g, old, new)
    with self.assertRaises(ValueError):
      propose(g, assessment, selected=(OTHER,))
    changed = ControlledRebuildGraph(g.nodes, g.edges + (Edge(BASE, OTHER, "reference"),))
    with self.assertRaises(ValueError):
      propose(changed, assessment)

  def test_fingerprints_are_deterministic_and_target_bound(self):
    g = graph()
    old, new = csv_states(g)
    assessment = assess(g, old, new)
    first = propose(g, assessment, selected=(BASE, HIST))
    second = propose(g, assessment, selected=(HIST, BASE))
    self.assertEqual(first.to_dict(), second.to_dict())
    self.assertEqual(first.to_dict()["proposal_fingerprint"], first.fingerprint)
    third = _propose_assessed_identity_rebuild(
      graph=g, assessment=assessment, changed_dataset_keys=(BASE, HIST),
      profile_name="dev", target_system_short="dwh", scope_key="all",
    )
    self.assertNotEqual(first.fingerprint, third.fingerprint)


def test_policy_adapter_builds_full_report_and_leaves_existing_gate_unchanged():
  from metadata.architecture.report_builder import build_architecture_change_report
  g = graph()
  old, new = csv_states(g)
  for key in (RAW, STAGE):
    old = change_columns(old, key, (col("ean"), col("internal_id", role="business_key")))
    new = change_columns(new, key, (col("ean", role="business_key"), col("internal_id")))
  report = build_architecture_change_report(previous_state=old, current_state=new, policy=policy())
  assessment = assess_identity_rebuild_policy(graph=g, previous_state=old, current_state=new, policy=policy())
  assert report.is_blocked
  assert assessment.report_fingerprint == report.report_fingerprint
  proposal = propose_policy_identity_rebuild(
    graph=g, previous_state=old, current_state=new, policy=policy(),
    profile_name="dev", target_system_short="pgdwh", scope_key="all",
    changed_dataset_keys=(BASE,), reset_history_dataset_keys=(HIST,),
  )
  assert len(proposal.rebuild_candidate_decision_indexes) == 6
  assert proposal.remaining_scope_blocker_indexes == ()
  assert proposal.rebuild_proposal.plan.requires_history_reset_approval
  after = build_architecture_change_report(previous_state=old, current_state=new, policy=policy())
  assert after.is_blocked and after.report_fingerprint == report.report_fingerprint
