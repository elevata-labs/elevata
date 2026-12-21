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

from dataclasses import asdict, dataclass
import hashlib
import json

from .controlled_rebuild import RebuildExecutionScopeBinding, _keys
from .controlled_rebuild_planning import ControlledRebuildProposal, propose_initial_load
from .controlled_rebuild_execution_selection import (
  ControlledRebuildExecutionSelection, build_controlled_rebuild_execution_selection,
)
from .controlled_rebuild_retained_coverage import (
  RetainedCoveragePreparation, prepare_retained_rebuild_coverage, retained_requirements,
)
from .controlled_rebuild_scope import build_controlled_rebuild_graph
from .controlled_rebuild_history_reset import (
  HistoryResetPreparation, prepare_history_resets,
)
from .controlled_rebuild_source_coverage import (
  RebuildSourceCoveragePreparation, prepare_rebuild_source_coverage,
)
from .execution_impact import build_execution_impact_selection
from .state import ArchitectureState


class ControlledRebuildReviewError(ValueError):
  """The operational request cannot be confirmed against current control evidence."""


@dataclass(frozen=True, order=True)
class ControlledRebuildReviewIssue:
  dataset_key: str
  code: str
  detail: str = ""


@dataclass(frozen=True)
class ControlledRebuildReview:
  """Read-only review of one operational request in the existing control context.

  The confirmation binding covers metadata, the normal Architecture Control
  gate, source/retained preparations and the exact destructive intent. It is
  not a persisted architecture approval, physical validation or execution
  permit. Runtime checks and the ordinary execution guard remain mandatory.
  """

  proposal: ControlledRebuildProposal
  source_preparation: RebuildSourceCoveragePreparation
  retained_preparation: RetainedCoveragePreparation
  history_reset_preparation: HistoryResetPreparation
  architecture_preview_fingerprint: str
  architecture_gate_status: str
  architecture_review_status: str
  architecture_approval_id: str | None
  impact_plan_fingerprint: str | None
  execution_selection: ControlledRebuildExecutionSelection | None
  issues: tuple[ControlledRebuildReviewIssue, ...]
  identity_policy_authorization: object | None = None

  @property
  def can_confirm(self):
    return (not self.issues and self.execution_selection is not None
            and (self.proposal.plan.intent != "IDENTITY_REBUILD" or self.identity_policy_authorization is not None))

  def fingerprint_payload(self):
    return {
      "artifact_type": "controlled_rebuild_review",
      "artifact_version": 3,
      "proposal": self.proposal.to_dict(),
      "source_preparation": self.source_preparation.to_dict(),
      "retained_preparation": self.retained_preparation.to_dict(),
      "history_reset_preparation": self.history_reset_preparation.to_dict(),
      "architecture_preview_fingerprint": self.architecture_preview_fingerprint,
      "architecture_gate_status": self.architecture_gate_status,
      "architecture_review_status": self.architecture_review_status,
      "architecture_approval_id": self.architecture_approval_id,
      "impact_plan_fingerprint": self.impact_plan_fingerprint,
      "execution_selection": self.execution_selection.to_dict() if self.execution_selection else None,
      "history_reset_dataset_keys": list(self.proposal.plan.history_reset_dataset_keys),
      "issues": [asdict(item) for item in self.issues],
      **({"identity_policy_authorization": self.identity_policy_authorization.to_dict()}
         if self.identity_policy_authorization is not None else {}),
    }

  @property
  def fingerprint(self):
    canonical = json.dumps(self.fingerprint_payload(), sort_keys=True,
                           ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

  def to_dict(self):
    return {**self.fingerprint_payload(), "review_fingerprint": self.fingerprint,
            "can_confirm": self.can_confirm}


def build_controlled_rebuild_review(
  scope, *, no_deps=False, source_dataset_ids=(), bizcore_dataset_keys=(),
  all_datasets=False, reset_history_dataset_keys=(),
):
  """Compose a review using Architecture Control's authoritative current state.

  This is the opt-in operational path. No approval is written and no load
  command is called. Identity repair remains a separate policy assessment.
  """
  from .control import build_architecture_control_context
  from .execution_preview import (
    build_architecture_execution_preview, resolve_architecture_execution_scope,
  )

  resolution = resolve_architecture_execution_scope(scope, no_deps=no_deps)
  context = build_architecture_control_context(
    scope, execution_dataset_keys=resolution.execution_dataset_keys,
    dependency_mode=resolution.dependency_mode,
  )
  preview = build_architecture_execution_preview(
    scope, control_context=context, no_deps=no_deps, execution_scope_resolution=resolution,
  )
  return build_controlled_rebuild_review_from_context(
    scope, context=context, preview=preview, execution_scope_resolution=resolution,
    source_dataset_ids=source_dataset_ids, bizcore_dataset_keys=bizcore_dataset_keys,
    all_datasets=all_datasets, reset_history_dataset_keys=reset_history_dataset_keys,
  )


def build_controlled_rebuild_review_from_context(
  scope, *, context, preview, execution_scope_resolution,
  source_dataset_ids=(), bizcore_dataset_keys=(), all_datasets=False, reset_history_dataset_keys=(),
):
  """Compose the review using the same just-resolved control context and preview.

  The execution service already resolves these authoritative objects. Reuse
  them rather than rebuilding another control preview or execution scope.
  The final review checks that all bindings match.
  """
  current = context.current_state
  previous = context.baseline_resolution.previous_state
  if not isinstance(current, ArchitectureState) or not isinstance(previous, ArchitectureState):
    raise ControlledRebuildReviewError("Controlled Rebuild requires a resolved architecture comparison baseline.")
  graph = build_controlled_rebuild_graph(current_state=current)
  proposal = propose_initial_load(
    graph, profile_name=context.artifact_context.profile_name,
    target_system_short=context.artifact_context.target_system_short,
    scope_key=scope.key, architecture_fingerprint=current.fingerprint,
    baseline_fingerprint=previous.fingerprint, report_fingerprint=context.report.report_fingerprint,
    execution_scope_resolution=execution_scope_resolution, source_dataset_ids=source_dataset_ids,
    bizcore_dataset_keys=bizcore_dataset_keys, all_datasets=all_datasets,
    reset_history_dataset_keys=reset_history_dataset_keys,
  )
  source = prepare_rebuild_source_coverage(proposal=proposal, graph=graph)
  retained = prepare_retained_rebuild_coverage(proposal=proposal, graph=graph, current_state=current)
  history = prepare_history_resets(proposal=proposal, graph=graph, current_state=current)
  return _review(
    context=context, preview=preview, proposal=proposal, graph=graph, source_preparation=source,
    retained_preparation=retained, history_reset_preparation=history,
  )


def _review(*, context, preview, proposal, graph, source_preparation, retained_preparation, history_reset_preparation,
            identity_policy_authorization=None, identity_base_selection=None, identity_merge_delete_keys=()):
  if not isinstance(proposal, ControlledRebuildProposal):
    raise ControlledRebuildReviewError("Expected the current Controlled Rebuild proposal.")
  plan = proposal.plan
  identity = plan.intent == "IDENTITY_REBUILD"
  if identity:
    from .identity_rebuild_execution import IdentityRebuildAuthorization
    if not isinstance(identity_policy_authorization, IdentityRebuildAuthorization) or identity_base_selection is None:
      raise ControlledRebuildReviewError("Identity Rebuild requires exact policy authorization.")
  elif identity_policy_authorization is not None or identity_base_selection is not None:
    raise ControlledRebuildReviewError("An operational review cannot authorize an identity-policy exception.")
  current = context.current_state
  previous = context.baseline_resolution.previous_state
  report = context.report
  runtime = context.artifact_context
  binding = RebuildExecutionScopeBinding.from_resolution(preview)
  if (not isinstance(current, ArchitectureState) or not isinstance(previous, ArchitectureState)
      or plan.architecture_fingerprint != current.fingerprint
      or plan.baseline_fingerprint != previous.fingerprint
      or report.current_fingerprint != current.fingerprint
      or report.previous_fingerprint != previous.fingerprint
      or plan.report_fingerprint != report.report_fingerprint
      or preview.report_fingerprint != report.report_fingerprint
      or context.review_status.report_fingerprint != report.report_fingerprint
      or plan.profile_name != runtime.profile_name
      or plan.target_system_short != runtime.target_system_short
      or plan.scope_key != context.scope.key or plan.scope_key != preview.scope_key
      or binding != plan.execution_scope_binding
      or tuple(context.execution_dataset_keys) != binding.execution_dataset_keys
      or context.execution_dependency_mode != binding.dependency_mode
      or preview.approval_id != context.review_status.approval_id
      or preview.review_status != context.review_status.status):
    raise ControlledRebuildReviewError("Controlled Rebuild does not match the current Architecture Control preview.")
  if (not isinstance(source_preparation, RebuildSourceCoveragePreparation)
      or not isinstance(retained_preparation, RetainedCoveragePreparation)
      or source_preparation.proposal_fingerprint != proposal.fingerprint
      or retained_preparation.proposal_fingerprint != proposal.fingerprint
      or not isinstance(history_reset_preparation, HistoryResetPreparation)
      or history_reset_preparation.proposal_fingerprint != proposal.fingerprint
      or tuple(contract.history.dataset_key for contract in history_reset_preparation.reset_contracts)
         != plan.history_reset_dataset_keys):
    raise ControlledRebuildReviewError("Controlled Rebuild coverage preparation changed.")

  issues = set()

  def issue(key, code, detail=""):
    issues.add(ControlledRebuildReviewIssue(key, code, detail))

  # Keep the existing policy/review gate authoritative, even for an
  # operational request with a complete acquisition contract.
  if not context.baseline_resolution.can_execute or (
      (not identity and (not preview.gate.can_execute or report.is_blocked))
      or (identity and (preview.gate.status != "blocked_by_policy" or not report.is_blocked))
  ):
    issue(plan.scope_key, "ARCHITECTURE_GATE_NOT_READY")
  impact_fingerprint = None
  execution_selection = None
  impact_plan = context.execution_impact_plan
  if impact_plan is None or preview.impact_plan_binding is None:
    issue(plan.scope_key, "EXECUTION_IMPACT_UNAVAILABLE")
  else:
    try:
      selection = identity_base_selection if identity else build_execution_impact_selection(
        impact_plan, execution_dataset_keys=binding.execution_dataset_keys,
      )
      if selection.plan_fingerprint != preview.impact_plan_binding.plan_fingerprint:
        issue(plan.scope_key, "EXECUTION_IMPACT_CHANGED")
      else:
        impact_fingerprint = selection.plan_fingerprint
    except ValueError:
      issue(plan.scope_key, "EXECUTION_IMPACT_NOT_EXECUTABLE")
    if impact_fingerprint is not None:
      try:
        execution_selection = build_controlled_rebuild_execution_selection(
          proposal=proposal, graph=graph, original_selection=selection,
          original_merge_delete_dataset_keys=identity_merge_delete_keys if identity else preview.merge_delete_dataset_keys,
        )
      except ValueError as exc:
        issue(plan.scope_key, "REBUILD_EXECUTION_SELECTION_INVALID", str(exc))

  # Complete preparation coverage is required; absence of issues alone
  # does not prove that the preparer actually supplied every contract.
  requirements = {item.dataset_key: item.provision for item in proposal.coverage_requirements}
  if (len(requirements) != len(proposal.coverage_requirements)
      or set(requirements) != set(plan.full_coverage_required_dataset_keys)):
    raise ControlledRebuildReviewError("Controlled Rebuild coverage requirements do not match the plan.")
  expected_raw = {
    key: "full" if provision == "FULL_EXTRACTION" else "configured"
    for key, provision in requirements.items()
    if provision in {"FULL_EXTRACTION", "CONFIGURED_SOURCE_READ"}
  }
  raw = {item.dataset_key: item.extraction_mode for item in source_preparation.raw_contracts}
  # An explicit preparation issue already explains a missing contract.
  # Report unexplained missing contracts against the actual dataset, not
  # the selected scope (e.g. "all"). Unexpected/duplicate contracts are
  # still errors even when the preparer also reports issues.
  source_issue_keys = {item.dataset_key for item in source_preparation.unresolved_source_requirements}
  for key in sorted(expected_raw.keys() | raw.keys()):
    if key not in raw and key in source_issue_keys:
      continue
    if raw.get(key) != expected_raw.get(key):
      issue(key, "SOURCE_CONTRACTS_INCOMPLETE", "No matching complete source-read contract was prepared.")
  if len(raw) != len(source_preparation.raw_contracts):
    issue("", "SOURCE_CONTRACTS_INCOMPLETE", "Duplicate source-read contracts were prepared.")
  expected_retained = retained_requirements(proposal)
  retained = {item.dataset_key: item.provision for item in retained_preparation.retained_contracts}
  retained_issue_keys = {item.dataset_key for item in retained_preparation.unresolved_retained_requirements}
  for key in sorted(expected_retained.keys() | retained.keys()):
    if key not in retained and key in retained_issue_keys:
      continue
    if retained.get(key) != expected_retained.get(key):
      issue(key, "RETAINED_CONTRACTS_INCOMPLETE", "No matching retained-input contract was prepared.")
  if len(retained) != len(retained_preparation.retained_contracts):
    issue("", "RETAINED_CONTRACTS_INCOMPLETE", "Duplicate retained-input contracts were prepared.")
  for item in source_preparation.unresolved_source_requirements:
    issue(item.dataset_key, item.code, item.detail)
  for item in retained_preparation.unresolved_retained_requirements:
    issue(item.dataset_key, item.code)
  for key, provision in requirements.items():
    if provision in {"EXTERNAL", "UNRESOLVED"}:
      issue(key, "COVERAGE_NOT_QUALIFIED")
  for item in proposal.review_requirements:
    # Metadata qualification resolves only the native-capability question,
    # never the runtime obligation to read and validate the actual rows.
    if item.code == "FULL_EXTRACTION_CAPABILITY_REQUIRED" and raw.get(item.dataset_key) == "full":
      continue
    issue(item.dataset_key, item.code)

  return ControlledRebuildReview(
    proposal=proposal, source_preparation=source_preparation, retained_preparation=retained_preparation,
    history_reset_preparation=history_reset_preparation,
    architecture_preview_fingerprint=preview.preview_fingerprint,
    architecture_gate_status=preview.gate.status, architecture_review_status=preview.review_status,
    architecture_approval_id=preview.approval_id if preview.review_status == "approved" else None,
    impact_plan_fingerprint=impact_fingerprint, execution_selection=execution_selection, issues=tuple(sorted(issues)),
    identity_policy_authorization=identity_policy_authorization,
  )


def require_current_rebuild_confirmation(
  review, *, expected_review_fingerprint, confirmed_history_reset_dataset_keys=(),
):
  """Validate one explicit submit against a freshly rebuilt server-side review.

  The caller must rebuild the review in the selected runtime immediately before
  validation. Confirmation neither promotes metadata nor permits SQL by itself.
  """
  if not isinstance(review, ControlledRebuildReview):
    raise ControlledRebuildReviewError("Expected the current Controlled Rebuild review.")
  if expected_review_fingerprint != review.fingerprint:
    raise ControlledRebuildReviewError("Controlled Rebuild review changed. Review the current request.")
  if not review.can_confirm:
    raise ControlledRebuildReviewError("Controlled Rebuild has unresolved review requirements.")
  try:
    confirmed = _keys(confirmed_history_reset_dataset_keys, "confirmed history resets")
  except (TypeError, ValueError) as exc:
    raise ControlledRebuildReviewError(str(exc)) from exc
  if confirmed != review.proposal.plan.history_reset_dataset_keys:
    raise ControlledRebuildReviewError("Explicit confirmation must match the exact history reset selection.")


@dataclass(frozen=True)
class ControlledRebuildConfirmation:
  """Submitted intent and fingerprint, not a caller-provided review or permit."""

  expected_review_fingerprint: str
  source_dataset_ids: tuple[int, ...] = ()
  bizcore_dataset_keys: tuple[str, ...] = ()
  all_datasets: bool = False
  reset_history_dataset_keys: tuple[str, ...] = ()
  confirmed_history_reset_dataset_keys: tuple[str, ...] = ()

  def confirm(self, scope, *, context, preview, execution_scope_resolution):
    review = build_controlled_rebuild_review_from_context(
      scope, context=context, preview=preview, execution_scope_resolution=execution_scope_resolution,
      source_dataset_ids=self.source_dataset_ids, bizcore_dataset_keys=self.bizcore_dataset_keys,
      all_datasets=self.all_datasets, reset_history_dataset_keys=self.reset_history_dataset_keys,
    )
    require_current_rebuild_confirmation(
      review, expected_review_fingerprint=self.expected_review_fingerprint,
      confirmed_history_reset_dataset_keys=self.confirmed_history_reset_dataset_keys,
    )
    return review


def confirm_controlled_rebuild_request(
  scope, *, expected_review_fingerprint, confirmed_history_reset_dataset_keys=(),
  no_deps=False, source_dataset_ids=(), bizcore_dataset_keys=(),
  all_datasets=False, reset_history_dataset_keys=(),
):
  """Rebuild the reviewed request server-side at confirmation time.

  No caller-provided proposal, coverage object or gate can authorize a
  request. The returned current review is input to runtime preflight, not
  permission to change physical objects.
  """
  review = build_controlled_rebuild_review(
    scope, no_deps=no_deps, source_dataset_ids=source_dataset_ids,
    bizcore_dataset_keys=bizcore_dataset_keys, all_datasets=all_datasets,
    reset_history_dataset_keys=reset_history_dataset_keys,
  )
  require_current_rebuild_confirmation(
    review, expected_review_fingerprint=expected_review_fingerprint,
    confirmed_history_reset_dataset_keys=confirmed_history_reset_dataset_keys,
  )
  return review
