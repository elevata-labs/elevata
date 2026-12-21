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

from dataclasses import dataclass, replace

from .controlled_rebuild_policy import assess_identity_rebuild_policy, _propose_assessed_identity_rebuild
from .controlled_rebuild_scope import (
  build_controlled_rebuild_graph, resolve_identity_rebuild_scope, identity_execution_dataset_keys,
)
from .execution_impact import ExecutionImpactSelection
from .state import ArchitectureState


@dataclass(frozen=True)
class IdentityRebuildAuthorization:
  """Exact policy findings covered by explicit identity reconstruction, not an ordinary approval."""
  assessment_fingerprint: str
  policy_proposal_fingerprint: str
  requested_dataset_keys: tuple[str, ...]
  covered_columns: tuple[tuple[str, str], ...]
  related_change_dataset_keys: tuple[str, ...]
  semantic_review_pending: bool = False

  def to_dict(self):
    return {
      "assessment_fingerprint": self.assessment_fingerprint,
      "policy_proposal_fingerprint": self.policy_proposal_fingerprint,
      "requested_dataset_keys": list(self.requested_dataset_keys),
      "covered_columns": [{"dataset_key": k, "column_name": c} for k, c in self.covered_columns],
      "related_change_dataset_keys": list(self.related_change_dataset_keys),
      "semantic_review_pending": self.semantic_review_pending,
    }


def narrow_identity_execution_scope(*, graph, changed_dataset_keys, selected_resolution):
  """Derive the exact repair execution from the selected scope's normal order.

  The selected scope remains an upper bound. Never silently expand it, omit
  required inputs or execute unrelated tasks. The filtered order retains the
  existing dependency scheduler's ordering and mandatory companions.
  """
  scope = resolve_identity_rebuild_scope(graph, changed_dataset_keys=changed_dataset_keys)
  required = set(identity_execution_dataset_keys(graph, changed_dataset_keys=changed_dataset_keys))
  order = tuple(selected_resolution.execution_dataset_keys)
  if len(order) != len(set(order)):
    raise ValueError("Identity Rebuild execution scope contains duplicate datasets.")
  missing = required - set(order)
  if missing:
    raise ValueError("Identity Rebuild requires every affected dataset and prerequisite in the selected execution scope: "
                     + ", ".join(sorted(missing)) + ". Expand the scope before rebuilding.")
  by_key = dict(zip(order, selected_resolution.execution_order))
  if len(by_key) != len(order) or len(selected_resolution.execution_order) != len(order):
    raise ValueError("Identity Rebuild execution order changed.")
  narrowed = replace(
    selected_resolution,
    roots=tuple(by_key[key] for key in scope.affected_dataset_keys),
    execution_order=tuple(by_key[key] for key in order if key in required),
  )
  return narrowed


def build_identity_execution_context(scope, *, changed_dataset_keys, selected_resolution, selected_context):
  """Build the same narrowly scoped context and preview for review and submit."""
  from .control import build_architecture_control_context
  from .execution_preview import build_architecture_execution_preview
  from metadata.materialization.policy import load_materialization_policy

  state = selected_context.current_state
  previous = selected_context.baseline_resolution.previous_state
  if not isinstance(state, ArchitectureState) or not isinstance(previous, ArchitectureState):
    raise ValueError("Identity Rebuild requires resolved architecture states.")
  graph = build_controlled_rebuild_graph(current_state=state)
  assessment = assess_identity_rebuild_policy(
    graph=graph, previous_state=previous, current_state=state, policy=load_materialization_policy(),
  )
  # Include independently changed identities reached through the affected
  # closure. Resolve the same policy roots as the final bound review.
  unbound = _propose_assessed_identity_rebuild(
    graph=graph, assessment=assessment, changed_dataset_keys=changed_dataset_keys,
    profile_name=selected_context.artifact_context.profile_name,
    target_system_short=selected_context.artifact_context.target_system_short, scope_key=scope.key,
  )
  resolution = narrow_identity_execution_scope(
    graph=graph, changed_dataset_keys=unbound.rebuild_proposal.scope.root_dataset_keys,
    selected_resolution=selected_resolution,
  )
  context = build_architecture_control_context(
    scope, artifact_context=selected_context.artifact_context,
    execution_dataset_keys=resolution.execution_dataset_keys,
    dependency_mode=resolution.dependency_mode, review_execution_only=True,
  )
  if context.current_state != state or context.baseline_resolution.previous_state != previous:
    raise ValueError("Identity Rebuild metadata or baseline changed during scope resolution. Review again.")
  preview = build_architecture_execution_preview(
    scope, control_context=context, execution_scope_resolution=resolution,
    no_deps=resolution.dependency_mode == "target_only",
  )
  preview = replace(preview, scope_label=f"Identity Rebuild ({len(resolution.execution_dataset_keys)} datasets)")
  return context, preview, resolution


def authorize_identity_report(*, graph, policy_proposal, report):
  """Fail closed for any unrelated or unsupported change in the reviewed scope.

  Only the classified identity role/expression changes and ordinary role-only
  RAW/STAGE prerequisites belong to this explicit identity reconstruction.
  No general policy override, retirement or schema evolution. A non-Calendar
  semantic change may coexist with a physical identity repair: the execution
  must leave the recorded semantic contract unchanged for normal review.
  """
  assessment = policy_proposal.assessment
  proposal = policy_proposal.rebuild_proposal
  closure = resolve_identity_rebuild_scope(graph, changed_dataset_keys=proposal.scope.root_dataset_keys)
  affected = set(closure.affected_dataset_keys)
  related = affected | set(closure.prerequisite_dataset_keys)
  executed = set(proposal.plan.execution_scope_binding.execution_dataset_keys)
  if not related <= executed:
    raise ValueError("Identity Rebuild requires the complete affected scope and prerequisites.")
  if not report.is_blocked:
    raise ValueError("Identity Rebuild requires an identity policy block.")
  if report.dataset_changes or report.calendar_changes:
    raise ValueError("Identity Rebuild cannot authorize other dataset or Calendar changes. "
                     "Select the affected target scope with dependencies, or review the other changes separately.")
  if proposal.plan.report_fingerprint != report.report_fingerprint:
    raise ValueError("Identity Rebuild report changed.")
  covered = {
    (finding.dataset_key, finding.column_name, finding.action_type, finding.policy_code)
    for finding in assessment.findings
    if finding.decision_index in policy_proposal.rebuild_candidate_decision_indexes
  }
  actual = {
    (decision.dataset_key, decision.column_name, decision.action_type, decision.code)
    for decision in report.policy_decisions if decision.is_blocking
  }
  if not actual or covered != actual:
    raise ValueError("The selected Identity Rebuild does not resolve every blocking decision in the execution scope.")
  change_keys = set()
  covered_columns = {(key, col) for key, col, _, _ in covered}
  actions = {item.dataset_key: item.kind for item in proposal.plan.actions}
  for key, col in covered_columns:
    if key not in affected or actions.get(key) not in {"FULL_REBUILD", "RESET_HISTORY", "RECREATE_VIEW"}:
      raise ValueError(f"Identity contract must be physically reconstructed: {key}.{col}.")
  lower_role_changes = set()
  for change in report.column_changes:
    key = change.dataset_key
    change_keys.add(key)
    if (key, change.column_name) in covered_columns:
      continue
    node = graph.by_key.get(key)
    details = change.details or {}
    if (key not in related or not node or node.layer not in {"raw", "stage"}
        or change.change_type != "COLUMN_CHANGED"
        or set(details.get("changed_fields") or ()) != {"system_role"}
        or details.get("unknown_previous_fields")):
      raise ValueError(f"Unrelated or unsupported column change: {key}.{change.column_name}.")
    lower_role_changes.add((key, change.column_name))
  for decision in report.policy_decisions:
    if decision.is_blocking:
      continue
    key = decision.dataset_key
    node = graph.by_key.get(key)
    if (not node or key not in related or node.layer not in {"raw", "stage"}
        or not any(k == key for k, _ in lower_role_changes)
        or not (
          decision.action_type == "UPDATE_COLUMN_CONTRACT"
          and decision.code == "COLUMN_ROLE_UPDATE_ALLOWED"
          and (key, decision.column_name) in lower_role_changes
          or node.layer == "stage" and decision.action_type == "REBUILD_DATASET"
          and decision.code == "REBUILD_DATASET_PREFLIGHT_REQUIRED"
        )):
      raise ValueError(f"Resolve the unrelated architecture action separately: {key} ({decision.action_type}).")
    change_keys.add(key)
  if not change_keys <= related:
    raise ValueError("Identity Rebuild includes an unrelated change.")
  if set(proposal.plan.history_reset_dataset_keys) != set(proposal.scope.affected_history_dataset_keys):
    raise ValueError("Explicitly select every affected history for reset, or use external migration and reconciliation.")
  return IdentityRebuildAuthorization(
    assessment.fingerprint, policy_proposal.fingerprint,
    policy_proposal.requested_dataset_keys, tuple(sorted(covered_columns)), tuple(sorted(change_keys)),
    semantic_review_pending=report.semantic_has_changes,
  )


def build_identity_base_selection(*, authorization, proposal, impact_plan, graph):
  """Derive a separate executable selection; never edit the blocked impact plan.

  Only policy/approval blockers and their modeled propagation may be resolved
  by the separately confirmed authorization. Other missing evidence is fatal.
  """
  plan = proposal.plan
  order = plan.execution_scope_binding.execution_dataset_keys
  if impact_plan is None:
    raise ValueError("Identity Rebuild requires an available Execution Impact Plan.")
  items = {item.dataset_key: item for item in impact_plan.items}
  if (set(items) != set(order) or len(items) != len(impact_plan.items)
      or impact_plan.report_fingerprint != plan.report_fingerprint
      or impact_plan.architecture_fingerprint != plan.architecture_fingerprint
      or impact_plan.baseline_fingerprint != plan.baseline_fingerprint):
    raise ValueError("Identity Rebuild impact binding changed.")
  actions = {action.dataset_key: action.kind for action in plan.actions}
  permitted = set(authorization.related_change_dataset_keys) | set(proposal.scope.affected_dataset_keys)
  decisions = []
  for key in order:
    item = items[key]
    action = actions[key]
    decision = item.decision
    if decision == "BLOCKED":
      if (key not in permitted or not set(item.reason_codes) <= {
          "POLICY_BLOCKED", "UPSTREAM_BLOCKED", "APPROVAL_REQUIRED",
          "UPSTREAM_REBUILD_REQUIRED", "UPSTREAM_EXECUTION_REQUIRED",
        } or any(e.is_unavailable_required and e.evidence_type != "architecture_approval"
                 for e in item.evidence)):
        raise ValueError(f"Identity Rebuild cannot resolve the execution blocker for {key}: {', '.join(item.reason_codes)}.")
      if action in {"FULL_REBUILD", "RECREATE_VIEW"}:
        decision = "FULL_REBUILD"
      elif action == "RESET_HISTORY":
        decision = "INCREMENTAL_EXECUTE"
      elif graph.by_key[key].layer in {"raw", "stage"} and action in {"CONFIGURED_LOAD", "FULL_EXTRACT"}:
        decision = "FULL_REBUILD"
      else:
        raise ValueError(f"No physical recovery action for blocked dataset {key}.")
    decisions.append((key, decision))
  return ExecutionImpactSelection(impact_plan.plan_fingerprint, tuple(decisions))


def build_identity_rebuild_review_from_context(
  scope, *, context, preview, execution_scope_resolution, changed_dataset_keys, reset_history_dataset_keys,
):
  from .controlled_rebuild_review import _review
  from .controlled_rebuild_source_coverage import prepare_rebuild_source_coverage
  from .controlled_rebuild_retained_coverage import prepare_retained_rebuild_coverage
  from .controlled_rebuild_history_reset import prepare_history_resets
  from metadata.materialization.policy import load_materialization_policy
  from metadata.rendering.load_planner import effective_merge_delete_enabled

  current, previous = context.current_state, context.baseline_resolution.previous_state
  if (not isinstance(current, ArchitectureState) or not isinstance(previous, ArchitectureState)
      or not context.baseline_resolution.is_recorded or not context.baseline_resolution.can_execute
      or preview.gate.status != "blocked_by_policy"):
    raise ValueError("Identity Rebuild requires a recorded baseline and an identity policy block.")
  graph = build_controlled_rebuild_graph(current_state=current)
  assessment = assess_identity_rebuild_policy(
    graph=graph, previous_state=previous, current_state=current, policy=load_materialization_policy(),
  )
  policy_proposal = _propose_assessed_identity_rebuild(
    graph=graph, assessment=assessment, changed_dataset_keys=changed_dataset_keys,
    reset_history_dataset_keys=reset_history_dataset_keys,
    profile_name=context.artifact_context.profile_name,
    target_system_short=context.artifact_context.target_system_short, scope_key=scope.key,
    execution_scope_resolution=execution_scope_resolution,
    scoped_report_fingerprint=context.report.report_fingerprint,
  )
  proposal = policy_proposal.rebuild_proposal
  authorization = authorize_identity_report(graph=graph, policy_proposal=policy_proposal, report=context.report)
  base_selection = build_identity_base_selection(
    authorization=authorization, proposal=proposal, impact_plan=context.execution_impact_plan, graph=graph,
  )
  delete_keys = tuple(
    key for key, td in zip(execution_scope_resolution.execution_dataset_keys, execution_scope_resolution.execution_order)
    if effective_merge_delete_enabled(td, impact_decision=base_selection.decisions_by_key[key])
  )
  return _review(
    context=context, preview=preview, proposal=proposal, graph=graph,
    source_preparation=prepare_rebuild_source_coverage(proposal=proposal, graph=graph),
    retained_preparation=prepare_retained_rebuild_coverage(proposal=proposal, graph=graph, current_state=current),
    history_reset_preparation=prepare_history_resets(proposal=proposal, graph=graph, current_state=current),
    identity_policy_authorization=authorization, identity_base_selection=base_selection,
    identity_merge_delete_keys=delete_keys,
  )


@dataclass(frozen=True)
class IdentityRebuildConfirmation:
  expected_review_fingerprint: str
  changed_dataset_keys: tuple[str, ...]
  reset_history_dataset_keys: tuple[str, ...] = ()
  confirmed_history_reset_dataset_keys: tuple[str, ...] = ()

  def confirm(self, scope, *, context, preview, execution_scope_resolution):
    from .controlled_rebuild_review import require_current_rebuild_confirmation
    review = build_identity_rebuild_review_from_context(
      scope, context=context, preview=preview, execution_scope_resolution=execution_scope_resolution,
      changed_dataset_keys=self.changed_dataset_keys, reset_history_dataset_keys=self.reset_history_dataset_keys,
    )
    require_current_rebuild_confirmation(
      review, expected_review_fingerprint=self.expected_review_fingerprint,
      confirmed_history_reset_dataset_keys=self.confirmed_history_reset_dataset_keys,
    )
    return review


def identity_rebuild_action_rows(review):
  """Show every step in the exact repair execution, including prerequisites."""
  proposal = review.proposal
  from .controlled_rebuild_ui import initial_load_action_rows
  rows = {row["dataset_key"]: row for row in initial_load_action_rows(proposal.plan.actions, review.execution_selection)}
  actions = {action.dataset_key: action.kind for action in proposal.plan.actions}
  return tuple(
    rows.get(key, {"dataset_key": key, "label": "Configured processing (required input)", "kind": actions[key]})
    for key in proposal.plan.execution_scope_binding.execution_dataset_keys
  )


def parse_identity_rebuild_confirmation(values):
  """Decode explicit intent; authorization is freshly derived server-side."""
  import re
  from .controlled_rebuild import _keys

  def single(name):
    entries = values.getlist(name)
    if len(entries) != 1:
      raise ValueError(f"Missing or duplicate Identity Rebuild field: {name}.")
    return entries[0]

  if single("identity_rebuild") != "1" or single("identity_rebuild_confirmed") != "1":
    raise ValueError("Confirm the reviewed Identity Rebuild before executing.")
  fingerprint = single("identity_review_fingerprint")
  if not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
    raise ValueError("Identity Rebuild review is missing. Review again before executing.")
  roots = _keys(tuple(values.getlist("identity_root")), "identity rebuild roots")
  resets = _keys(tuple(values.getlist("identity_reset_history")), "history reset keys")
  confirmed = _keys(tuple(values.getlist("identity_confirm_reset")), "confirmed history resets")
  if not roots or resets != confirmed:
    raise ValueError("Confirm the exact affected history tables before executing.")
  return IdentityRebuildConfirmation(fingerprint, roots, resets, confirmed)
