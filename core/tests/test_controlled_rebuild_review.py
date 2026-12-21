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
from unittest.mock import patch

from metadata.architecture.controlled_rebuild_review import (
  _review, require_current_rebuild_confirmation, confirm_controlled_rebuild_request, ControlledRebuildReviewError,
  ControlledRebuildConfirmation,
)
from metadata.architecture.controlled_rebuild_raw_validation import RawSourceCoverageContract
from metadata.architecture.controlled_rebuild_history_reset import _prepare as prepare_history
from metadata.architecture.controlled_rebuild_source_coverage import SourceCoverageIssue
from tests.test_controlled_rebuild_planning import RAW, BASE, HIST, BIZ, OTHER_HIST, execution_resolution
from tests.test_controlled_rebuild_retained_coverage import Fixture


class ReviewFixture:
  def __init__(self, *, selection=None, g=None):
    f = Fixture(g=g, selection=selection)
    self.f = f
    self.proposal = f.proposal
    p = self.proposal.plan
    self.context = SimpleNamespace(
      current_state=f.current,
      baseline_resolution=SimpleNamespace(previous_state=f.previous, can_execute=True),
      report=SimpleNamespace(
        current_fingerprint=p.architecture_fingerprint, previous_fingerprint=p.baseline_fingerprint,
        report_fingerprint=p.report_fingerprint, is_blocked=False,
      ),
      artifact_context=SimpleNamespace(profile_name=p.profile_name, target_system_short=p.target_system_short),
      scope=SimpleNamespace(key=p.scope_key),
      review_status=SimpleNamespace(report_fingerprint=p.report_fingerprint, approval_id=None, status="not_required"),
      execution_dataset_keys=p.execution_scope_binding.execution_dataset_keys,
      execution_dependency_mode=p.execution_scope_binding.dependency_mode,
      execution_impact_plan=SimpleNamespace(
        plan_fingerprint="e" * 64, items=tuple(
          SimpleNamespace(dataset_key=key, decision="INCREMENTAL_EXECUTE")
          for key in p.execution_scope_binding.execution_dataset_keys
        ),
      ),
    )
    self.preview = SimpleNamespace(
      scope_key=p.scope_key, report_fingerprint=p.report_fingerprint,
      review_status="not_required", approval_id=None, preview_fingerprint="f" * 64,
      gate=SimpleNamespace(status="ready_no_changes", can_execute=True),
      impact_plan_binding=SimpleNamespace(plan_fingerprint="e" * 64),
      merge_delete_dataset_keys=(),
      dependency_mode=p.execution_scope_binding.dependency_mode,
      root_dataset_keys=p.execution_scope_binding.root_dataset_keys,
      execution_dataset_keys=p.execution_scope_binding.execution_dataset_keys,
    )
    self.source = f.raw_preparation()
    self.retained = f.prepare()
    for node in f.graph.nodes:
      target = f.targets[node.dataset_key]
      target.is_hist = node.is_history
      target.historize = node.historize
      target.incremental_strategy = node.incremental_strategy
    self.history = prepare_history(
      proposal=f.proposal, graph=f.graph, current_state=f.current,
      targets_by_key=f.targets, target_states_by_key=f.current.datasets_by_key,
    )

  def qualify_raw(self):
    # Metadata preparation itself is covered in the dedicated source tests.
    # This fixture supplies that result without database or source access.
    self.source = replace(self.source, raw_contracts=(
      RawSourceCoverageContract(
        dataset_key=RAW, target_dataset_id=self.f.targets[RAW].pk, source_dataset_id=1,
        acquisition_kind="RELATIONAL", extraction_mode="full",
        schema_name="physical_raw", table_name=RAW.split(".", 1)[1], metadata_fingerprint="a" * 64,
      ),
    ), unresolved_source_requirements=())

  def review(self, **overrides):
    return _review(**(dict(
      context=self.context, preview=self.preview, proposal=self.proposal, graph=self.f.graph,
      source_preparation=self.source, retained_preparation=self.retained, history_reset_preparation=self.history,
    ) | overrides))


def codes(review):
  return {item.code for item in review.issues}


class ControlledRebuildReviewTests(unittest.TestCase):
  def test_operational_review_uses_existing_no_changes_gate(self):
    f = ReviewFixture()
    review = f.review()
    self.assertTrue(review.can_confirm)
    self.assertEqual(review.architecture_gate_status, "ready_no_changes")
    self.assertIsNone(review.architecture_approval_id)
    self.assertEqual(review.impact_plan_fingerprint, "e" * 64)
    self.assertEqual(review.to_dict(), f.review().to_dict())
    self.assertEqual(review.to_dict()["review_fingerprint"], review.fingerprint)
    require_current_rebuild_confirmation(review, expected_review_fingerprint=review.fingerprint)
    self.assertEqual(f.f.verified_keys, [])  # No physical reads in review or confirmation.

  def test_existing_approval_binding_changes_review_fingerprint(self):
    f = ReviewFixture()
    old = f.review()
    f.context.review_status.status = f.preview.review_status = "approved"
    f.context.review_status.approval_id = f.preview.approval_id = "approval"
    f.preview.gate.status = "ready"
    current = f.review()
    self.assertTrue(current.can_confirm)
    self.assertEqual(current.architecture_approval_id, "approval")
    self.assertNotEqual(old.fingerprint, current.fingerprint)
    with self.assertRaisesRegex(ControlledRebuildReviewError, "review changed"):
      require_current_rebuild_confirmation(current, expected_review_fingerprint=old.fingerprint)

  def test_blocked_policy_pending_approval_and_missing_baseline_cannot_be_bypassed(self):
    for status in ("blocked_by_policy", "pending_approval", "baseline_missing"):
      with self.subTest(status=status):
        f = ReviewFixture()
        f.preview.gate.status = status
        f.preview.gate.can_execute = False
        review = f.review()
        self.assertIn("ARCHITECTURE_GATE_NOT_READY", codes(review))
        with self.assertRaisesRegex(ControlledRebuildReviewError, "unresolved"):
          require_current_rebuild_confirmation(review, expected_review_fingerprint=review.fingerprint)
    f = ReviewFixture()
    f.context.report.is_blocked = True
    self.assertFalse(f.review().can_confirm)

  def test_original_impact_plan_required_and_nonexecutable_decisions_not_overridden(self):
    f = ReviewFixture()
    for decision in ("BLOCKED", "REVALIDATE"):
      f.context.execution_impact_plan.items[0].decision = decision
      self.assertIn("EXECUTION_IMPACT_NOT_EXECUTABLE", codes(f.review()))
    f.context.execution_impact_plan.items[0].decision = "INCREMENTAL_EXECUTE"
    f.preview.impact_plan_binding.plan_fingerprint = "d" * 64
    self.assertIn("EXECUTION_IMPACT_CHANGED", codes(f.review()))
    f.context.execution_impact_plan = None
    self.assertIn("EXECUTION_IMPACT_UNAVAILABLE", codes(f.review()))

  def test_source_capability_is_qualified_by_preparation_only(self):
    f = ReviewFixture(selection={"source_dataset_ids": (1,)})
    before = f.review()
    self.assertFalse(before.can_confirm)
    self.assertIn("FULL_EXTRACTION_CAPABILITY_REQUIRED", codes(before))
    f.qualify_raw()
    after = f.review()
    self.assertTrue(after.can_confirm)
    self.assertNotEqual(before.fingerprint, after.fingerprint)
    self.assertEqual(f.f.verified_keys, [])
    f.source = replace(f.source, unresolved_source_requirements=(SourceCoverageIssue(RAW, "changed"),))
    self.assertFalse(f.review().can_confirm)

  def test_empty_preparation_does_not_hide_retained_or_source_obligations(self):
    f = ReviewFixture()
    f.retained = replace(f.retained, retained_contracts=())
    self.assertIn("RETAINED_CONTRACTS_INCOMPLETE", codes(f.review()))
    f = ReviewFixture(selection={"source_dataset_ids": (1,)})
    f.source = replace(f.source, raw_contracts=(), unresolved_source_requirements=())
    self.assertIn("SOURCE_CONTRACTS_INCOMPLETE", codes(f.review()))

  def test_source_preparation_failure_explains_actual_dataset_without_scope_duplicate(self):
    f = ReviewFixture(selection={"source_dataset_ids": (1,)})
    f.source = replace(f.source, raw_contracts=(), unresolved_source_requirements=(
      SourceCoverageIssue(RAW, "SOURCE_ACQUISITION_NOT_QUALIFIED", "Unsupported file adapter."),
    ))
    review = f.review()
    self.assertFalse(review.can_confirm)
    self.assertNotIn("SOURCE_CONTRACTS_INCOMPLETE", codes(review))
    issue, = (i for i in review.issues if i.code == "SOURCE_ACQUISITION_NOT_QUALIFIED")
    self.assertEqual(issue.dataset_key, RAW)
    self.assertEqual(issue.detail, "Unsupported file adapter.")
    from metadata.architecture.controlled_rebuild_ui import rebuild_issue_rows
    row, = rebuild_issue_rows((issue,))
    self.assertEqual(row["detail"], issue.detail)
    self.assertEqual(row["label"], "Complete source read cannot be verified")

  def test_explicit_history_reset_requires_exact_confirmation_of_current_review(self):
    f = ReviewFixture(selection={"source_dataset_ids": (1,), "reset_history_dataset_keys": (HIST,)})
    f.qualify_raw()
    review = f.review()
    self.assertTrue(review.can_confirm)
    self.assertEqual(review.to_dict()["history_reset_dataset_keys"], [HIST])
    for keys in ((), None, (OTHER_HIST,), (HIST, HIST), HIST, (HIST, OTHER_HIST)):
      with self.subTest(keys=keys), self.assertRaises(ControlledRebuildReviewError):
        require_current_rebuild_confirmation(review, expected_review_fingerprint=review.fingerprint,
                                             confirmed_history_reset_dataset_keys=keys)
    require_current_rebuild_confirmation(review, expected_review_fingerprint=review.fingerprint,
                                         confirmed_history_reset_dataset_keys=(HIST,))

  def test_history_reset_confirmation_cannot_replay_preserve_review(self):
    f = ReviewFixture(selection={"source_dataset_ids": (1,)})
    f.qualify_raw()
    preserve = f.review()
    with self.assertRaisesRegex(ControlledRebuildReviewError, "exact history reset"):
      require_current_rebuild_confirmation(preserve, expected_review_fingerprint=preserve.fingerprint,
                                           confirmed_history_reset_dataset_keys=(HIST,))
    reset = ReviewFixture(selection={"source_dataset_ids": (1,), "reset_history_dataset_keys": (HIST,)})
    reset.qualify_raw()
    with self.assertRaisesRegex(ControlledRebuildReviewError, "review changed"):
      require_current_rebuild_confirmation(reset.review(), expected_review_fingerprint=preserve.fingerprint,
                                           confirmed_history_reset_dataset_keys=(HIST,))

  def test_coverage_contract_drift_changes_review_fingerprint(self):
    f = ReviewFixture()
    before = f.review()
    contract, = f.retained.retained_contracts
    f.retained = replace(f.retained, retained_contracts=(replace(contract, schema_name="new_schema"),))
    self.assertNotEqual(before.fingerprint, f.review().fingerprint)
    with self.assertRaisesRegex(ControlledRebuildReviewError, "review changed"):
      require_current_rebuild_confirmation(f.review(), expected_review_fingerprint=before.fingerprint)

  def test_stale_scope_context_report_and_preparations_rejected(self):
    for target, attribute, value in (
      ("context", "execution_dataset_keys", (BASE, BIZ)),
      ("context", "execution_dependency_mode", "with_dependencies"),
      ("preview", "report_fingerprint", "a" * 64),
      ("preview", "approval_id", "obsolete"),
    ):
      with self.subTest(attribute=attribute):
        f = ReviewFixture()
        setattr(getattr(f, target), attribute, value)
        with self.assertRaises(ControlledRebuildReviewError):
          f.review()
    f = ReviewFixture()
    f.context.artifact_context.target_system_short = "other"
    with self.assertRaisesRegex(ControlledRebuildReviewError, "current Architecture Control"):
      f.review()
    f = ReviewFixture()
    f.retained = replace(f.retained, proposal_fingerprint="0" * 64)
    with self.assertRaisesRegex(ControlledRebuildReviewError, "preparation changed"):
      f.review()

  def test_unqualified_review_requirement_is_not_waived_by_confirmation(self):
    f = ReviewFixture()
    from metadata.architecture.controlled_rebuild_planning import RebuildReviewRequirement
    proposal = replace(f.proposal, review_requirements=(
      RebuildReviewRequirement(BIZ, "MANUAL_IDENTITY_REVIEW_REQUIRED"),
    ))
    f.source = replace(f.source, proposal_fingerprint=proposal.fingerprint)
    f.retained = replace(f.retained, proposal_fingerprint=proposal.fingerprint)
    f.history = replace(f.history, proposal_fingerprint=proposal.fingerprint)
    review = f.review(proposal=proposal)
    self.assertIn("MANUAL_IDENTITY_REVIEW_REQUIRED", codes(review))
    self.assertFalse(review.can_confirm)

  def test_configured_dependencies_need_no_retained_verification(self):
    from tests.test_controlled_rebuild_planning import STAGE
    f = ReviewFixture(selection={"bizcore_dataset_keys": (BIZ,), "execution_scope_resolution":
                                execution_resolution(RAW, STAGE, BASE, HIST, BIZ, roots=(BIZ,))})
    review = f.review()
    self.assertTrue(review.can_confirm)
    self.assertEqual(review.source_preparation.raw_contracts, ())
    self.assertEqual(review.retained_preparation.retained_contracts, ())


  def test_submitted_confirmation_rebuilds_from_the_existing_context_and_exact_scope(self):
    f = ReviewFixture(selection={"source_dataset_ids": (1,), "reset_history_dataset_keys": (HIST,)})
    f.qualify_raw()
    review = f.review()
    request = ControlledRebuildConfirmation(
      expected_review_fingerprint=review.fingerprint, source_dataset_ids=(1,),
      reset_history_dataset_keys=(HIST,), confirmed_history_reset_dataset_keys=(HIST,),
    )
    module = "metadata.architecture.controlled_rebuild_review"
    binding = dict(context=f.context, preview=f.preview,
                   execution_scope_resolution=f.proposal.plan.execution_scope_binding)
    with patch(module + ".build_controlled_rebuild_graph", return_value=f.f.graph) as graph, \
         patch(module + ".prepare_rebuild_source_coverage", return_value=f.source), \
         patch(module + ".prepare_retained_rebuild_coverage", return_value=f.retained), \
         patch(module + ".prepare_history_resets", return_value=f.history), \
         patch(module + ".build_controlled_rebuild_review", side_effect=AssertionError("Do not resolve another scope")):
      self.assertEqual(request.confirm(f.context.scope, **binding), review)
      graph.assert_called_once_with(current_state=f.f.current)
      with self.assertRaisesRegex(ControlledRebuildReviewError, "exact history reset"):
        replace(request, confirmed_history_reset_dataset_keys=()).confirm(f.context.scope, **binding)
      f.preview.preview_fingerprint = "d" * 64
      with self.assertRaisesRegex(ControlledRebuildReviewError, "review changed"):
        request.confirm(f.context.scope, **binding)

  def test_confirmation_rebuilds_server_side_review_and_rejects_stale_request(self):
    f = ReviewFixture()
    old = f.review()
    f.preview.preview_fingerprint = "d" * 64
    current = f.review()
    scope = object()
    with patch("metadata.architecture.controlled_rebuild_review.build_controlled_rebuild_review",
               return_value=current) as build:
      kwargs = dict(no_deps=True, bizcore_dataset_keys=(BIZ,))
      with self.assertRaisesRegex(ControlledRebuildReviewError, "review changed"):
        confirm_controlled_rebuild_request(scope, expected_review_fingerprint=old.fingerprint, **kwargs)
      confirmed = confirm_controlled_rebuild_request(scope, expected_review_fingerprint=current.fingerprint, **kwargs)
      self.assertEqual(confirmed, current)
      build.assert_called_with(
        scope, no_deps=True, bizcore_dataset_keys=(BIZ,), source_dataset_ids=(),
        all_datasets=False, reset_history_dataset_keys=(),
      )
      self.assertEqual(build.call_count, 2)


def test_review_composes_canonical_scope_preview_and_coverage(db, monkeypatch, target_schemas):
  """Exercise the actual scope resolver, preview, graph and metadata preparation."""
  import pytest
  from metadata.architecture import control
  from metadata.architecture.controlled_rebuild_review import build_controlled_rebuild_review
  from metadata.architecture.paths import ArchitectureArtifactContext
  from metadata.architecture.service import ArchitectureStateService
  from metadata.architecture.store import ArchitectureStateStore
  from metadata.models import TargetColumn, TargetDataset, TargetDatasetInput, TargetSchema

  bizcore, _ = TargetSchema.objects.get_or_create(
    short_name="bizcore", defaults={"schema_name": "bizcore", "display_name": "Bizcore"},
  )
  base = TargetDataset.objects.create(
    target_schema=target_schemas["rawcore"], target_dataset_name="review_base",
    materialization_type="table", incremental_strategy="merge", historize=False,
  )
  biz = TargetDataset.objects.create(
    target_schema=bizcore, target_dataset_name="review_consumer",
    materialization_type="table", incremental_strategy="merge",
  )
  for td in (base, biz):
    TargetColumn.objects.create(
      target_dataset=td, target_column_name="id", datatype="INTEGER", nullable=False,
      ordinal_position=1, active=True,
    )
  TargetDatasetInput.objects.create(target_dataset=biz, upstream_target_dataset=base, role="primary")
  current = ArchitectureStateService().build_current_state()
  artifact_context = ArchitectureArtifactContext("dev", "pgdwh")
  store = ArchitectureStateStore(context=artifact_context)
  store.save(current)
  before = store.state_file_path().read_bytes()
  scope = control.ArchitectureControlScope.from_target_dataset(biz)
  base_key, biz_key = "rawcore.review_base", "bizcore.review_consumer"
  calls = []
  # Use a known standard control context, leaving the actual preview and its
  # ordinary gate to derive readiness and bind the selected execution order.
  def context_for_scope(scope, *, execution_dataset_keys, dependency_mode):
    keys = tuple(execution_dataset_keys)
    calls.append((keys, dependency_mode))
    return SimpleNamespace(
      scope=scope, artifact_context=artifact_context, current_state=current,
      baseline_resolution=SimpleNamespace(previous_state=current, can_execute=True),
      report=SimpleNamespace(current_fingerprint=current.fingerprint, previous_fingerprint=current.fingerprint,
                             report_fingerprint="c" * 64, is_blocked=False, has_changes=False),
      review_status=SimpleNamespace(report_fingerprint="c" * 64, approval_id=None, status="not_required"),
      execution_dataset_keys=keys, execution_dependency_mode=dependency_mode,
      execution_impact_plan=SimpleNamespace(
        scope_key=scope.key, report_fingerprint="c" * 64, plan_fingerprint="e" * 64,
        assessed_count=len(keys), decision_counts={"INCREMENTAL_EXECUTE": len(keys)},
        items=tuple(SimpleNamespace(dataset_key=key, decision="INCREMENTAL_EXECUTE") for key in keys),
      ),
    )
  monkeypatch.setattr(control, "build_architecture_control_context", context_for_scope)
  selection = dict(bizcore_dataset_keys=(biz_key,))
  only = build_controlled_rebuild_review(scope, no_deps=True, **selection)
  full = build_controlled_rebuild_review(scope, no_deps=False, **selection)
  assert only.can_confirm and full.can_confirm
  assert calls == [((biz_key,), "target_only"), ((base_key, biz_key), "with_dependencies")]
  assert [c.dataset_key for c in only.retained_preparation.retained_contracts] == [base_key]
  assert not full.retained_preparation.retained_contracts
  assert only.fingerprint != full.fingerprint
  with pytest.raises(ControlledRebuildReviewError, match="review changed"):
    confirm_controlled_rebuild_request(scope, expected_review_fingerprint=only.fingerprint, no_deps=False, **selection)
  assert store.state_file_path().read_bytes() == before
