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

from .controlled_rebuild import _keys
from .controlled_rebuild_planning import ControlledRebuildProposal, propose_identity_rebuild
from .controlled_rebuild_scope import ControlledRebuildGraph, resolve_identity_rebuild_scope
from .diff import column_reconciliation_reason
from .report import ArchitectureChangeReport
from .state import ArchitectureState


_ENTITY_IDENTITY_ROLES = frozenset({"business_key", "surrogate_key", "entity_key"})
_IDENTITY_FIELDS = frozenset({"system_role", "surrogate_expression"})
_MANAGED_TABLES = frozenset({"table", "incremental"})


def _fingerprint(payload):
  canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
  return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class IdentityRebuildPolicyFinding:
  """Exact blocking decision in the authoritative report, never a policy override."""

  decision_index: int
  dataset_key: str
  column_name: str | None
  action_type: str
  policy_code: str
  disposition: str
  reason_code: str
  related_root_dataset_keys: tuple[str, ...] = ()


@dataclass(frozen=True)
class IdentityRebuildPolicyAssessment:
  architecture_fingerprint: str
  baseline_fingerprint: str | None
  report_fingerprint: str
  dependency_graph_fingerprint: str
  findings: tuple[IdentityRebuildPolicyFinding, ...]

  @property
  def candidate_root_dataset_keys(self):
    return tuple(sorted({
      item.dataset_key for item in self.findings if item.disposition == "IDENTITY_ROOT"
    }))

  def to_dict(self):
    return {
      "artifact_type": "identity_rebuild_policy_assessment",
      "artifact_version": 1,
      "architecture_fingerprint": self.architecture_fingerprint,
      "baseline_fingerprint": self.baseline_fingerprint,
      "report_fingerprint": self.report_fingerprint,
      "dependency_graph_fingerprint": self.dependency_graph_fingerprint,
      "findings": [asdict(item) for item in self.findings],
      "candidate_root_dataset_keys": list(self.candidate_root_dataset_keys),
    }

  @property
  def fingerprint(self):
    return _fingerprint(self.to_dict())


@dataclass(frozen=True)
class PolicyControlledRebuildProposal:
  """Report-bound rebuild proposal with no authority to execute blocked actions.

  Candidate decisions are only those which the proposed rebuild could address.
  All other in-scope blockers remain unresolved. Ordinary policy decisions,
  physical and semantic preflight, coverage evidence, and separate approval
  still apply. The normal Architecture Change Report is not modified.
  """

  assessment: IdentityRebuildPolicyAssessment
  rebuild_proposal: ControlledRebuildProposal
  requested_dataset_keys: tuple[str, ...]
  rebuild_candidate_decision_indexes: tuple[int, ...]
  remaining_scope_blocker_indexes: tuple[int, ...]
  outside_scope_blocker_indexes: tuple[int, ...]

  def fingerprint_payload(self):
    return {
      "artifact_type": "policy_controlled_rebuild_proposal",
      "artifact_version": 1,
      "assessment": self.assessment.to_dict(),
      "rebuild_proposal": self.rebuild_proposal.to_dict(),
      "requested_dataset_keys": list(self.requested_dataset_keys),
      "rebuild_candidate_decision_indexes": list(self.rebuild_candidate_decision_indexes),
      "remaining_scope_blocker_indexes": list(self.remaining_scope_blocker_indexes),
      "outside_scope_blocker_indexes": list(self.outside_scope_blocker_indexes),
    }

  @property
  def fingerprint(self):
    return _fingerprint(self.fingerprint_payload())

  def to_dict(self):
    return {**self.fingerprint_payload(), "proposal_fingerprint": self.fingerprint}


def assess_identity_rebuild_policy(
  *, graph: ControlledRebuildGraph, previous_state: ArchitectureState | None,
  current_state: ArchitectureState, policy,
) -> IdentityRebuildPolicyAssessment:
  """Recompute the complete report on the server; do not classify UI-supplied decisions.

  Full evaluation is needed even for a scoped request because one identity
  may have downstream consumers or required inputs outside the visible scope.
  """
  from .report_builder import build_architecture_change_report

  report = build_architecture_change_report(
    previous_state=previous_state, current_state=current_state, policy=policy,
  )
  return _assess_report(
    graph=graph, report=report, previous_state=previous_state, current_state=current_state,
  )


def _assess_report(*, graph, report: ArchitectureChangeReport, previous_state, current_state):
  by_key = graph.by_key
  current = current_state.datasets_by_key
  previous = previous_state.datasets_by_key if previous_state is not None else {}
  if (
    report.scope.mode != "all" or report.scope.schema_short is not None
    or report.scope.target_name is not None
    or tuple(report.scope.dataset_keys) != tuple(sorted(current))
    or set(by_key) != set(current)
    or len(current) != len(current_state.datasets)
    or (previous_state is not None and len(previous) != len(previous_state.datasets))
    or report.current_fingerprint != current_state.fingerprint
    or report.previous_fingerprint != (previous_state.fingerprint if previous_state is not None else None)
  ):
    raise ValueError("Identity rebuild assessment requires the authoritative full report, states and graph.")
  if len(report.policy_decisions) != len(report.migration_actions):
    raise ValueError("Architecture policy decisions do not match the migration actions.")

  # Inspect all blockers individually, even when a dataset has multiple
  # incompatible changes. Never infer eligibility solely from the text of
  # a RECONCILE_COLUMN decision.
  blocking = {}
  kinds = {}
  reasons = {}
  for index, (action, decision) in enumerate(zip(report.migration_actions, report.policy_decisions)):
    identity = ("dataset_key", "column_name", "action_type",
                "previous_dataset_key", "previous_column_name")
    if any(getattr(action, field) != getattr(decision, field) for field in identity):
      raise ValueError("Architecture policy decision does not match its migration action.")
    if not decision.is_blocking:
      continue
    blocking[index] = decision
    kind, reason = _classify_column_blocker(
      decision, report=report, by_key=by_key, previous=previous, current=current,
    )
    kinds[index], reasons[index] = kind, reason

  roots = {
    blocking[index].dataset_key for index, kind in kinds.items() if kind == "ROOT"
  }
  affected_by_root = {
    key: set(resolve_identity_rebuild_scope(graph, changed_dataset_keys=(key,)).affected_dataset_keys)
    for key in sorted(roots)
  }
  base_by_history = {history: base for base, history in graph.history_by_base.items()}

  def base_key(key):
    return base_by_history.get(key, key)

  findings = []
  for index, decision in blocking.items():
    key = decision.dataset_key
    kind, reason = kinds[index], reasons[index]
    related = ()
    disposition = "MANUAL_RECONCILIATION"
    if kind == "ROOT":
      disposition = "IDENTITY_ROOT"
      related = (key,)
    elif kind == "ROW_HASH":
      # Row hashes participate in detecting changed payload, not in defining
      # the entity's identity. Only qualify their recomputation alongside an
      # identified key change of that base/history pair.
      related = tuple(sorted(root for root in roots if base_key(root) == base_key(key)))
      reason = "IDENTITY_ROW_HASH_CHANGE" if related else "STANDALONE_ROW_HASH_CHANGE"
    elif kind == "DEPENDENT":
      related = tuple(sorted(root for root, affected in affected_by_root.items() if key in affected))
      reason = "DEPENDENT_IDENTITY_CHANGE" if related else "NO_REBUILD_IDENTITY_ROOT"
    if related and kind != "ROOT":
      disposition = "RELATED_REBUILD"
    findings.append(IdentityRebuildPolicyFinding(
      decision_index=index, dataset_key=key, column_name=decision.column_name,
      action_type=decision.action_type, policy_code=decision.code,
      disposition=disposition, reason_code=reason, related_root_dataset_keys=related,
    ))
  return IdentityRebuildPolicyAssessment(
    architecture_fingerprint=current_state.fingerprint,
    baseline_fingerprint=report.previous_fingerprint,
    report_fingerprint=report.report_fingerprint,
    dependency_graph_fingerprint=graph.fingerprint,
    findings=tuple(findings),
  )


def _classify_column_blocker(decision, *, report, by_key, previous, current):
  if decision.action_type != "RECONCILE_COLUMN" or decision.code != "COLUMN_RECONCILIATION_REQUIRED":
    return None, "OTHER_POLICY_BLOCK"
  key = decision.dataset_key
  node = by_key.get(key)
  old_ds, new_ds = previous.get(key), current.get(key)
  if (node is None or old_ds is None or new_ds is None or not old_ds.active
      or not new_ds.active or node.generated_calendar
      or node.layer not in {"rawcore", "bizcore", "serving"}
      or node.materialization_type not in _MANAGED_TABLES | {"view"}):
    return None, "UNSUPPORTED_IDENTITY_DATASET"

  matches = [
    change for change in report.column_changes
    if change.dataset_key == key and change.column_name == decision.column_name
  ]
  if len(matches) != 1 or not column_reconciliation_reason(matches[0]):
    return None, "AMBIGUOUS_COLUMN_CHANGE"
  change = matches[0]
  details = change.details or {}
  name = change.column_name
  old_cols, new_cols = old_ds.columns_by_name, new_ds.columns_by_name
  old, new = old_cols.get(name), new_cols.get(name)
  if (details.get("unknown_previous_fields") or
      any(col.unknown_contract_fields for col in (*old_ds.column_states, *new_ds.column_states))):
    return None, "UNKNOWN_COLUMN_CONTRACT"
  if (
    old_ds.dataset_fingerprint != new_ds.dataset_fingerprint
    or change.change_type != "COLUMN_CHANGED" or old is None or new is None
    or not old.active or not new.active
    or len(old_cols) != len(old_ds.column_states) or len(new_cols) != len(new_ds.column_states)
  ):
    return None, "UNSUPPORTED_PHYSICAL_OR_DATASET_CHANGE"
  fields = set(details.get("changed_fields") or ())
  if not fields or not fields <= _IDENTITY_FIELDS:
    return None, "UNSUPPORTED_PHYSICAL_OR_COLUMN_CHANGE"

  # The scope is deliberately limited to known, already active columns with
  # stable physical definitions. Adding, dropping, renaming or activating
  # identity columns would also require explicit physical migration support.
  old_payload, new_payload = old.fingerprint_payload(), new.fingerprint_payload()
  actual_fields = {
    field for field in old_payload.keys() | new_payload.keys()
    if field != "former_names" and old_payload.get(field) != new_payload.get(field)
  }
  if actual_fields != fields:
    return None, "COLUMN_EVIDENCE_MISMATCH"
  if "surrogate_expression" in fields and not (
    isinstance(old.surrogate_expression, str) and old.surrogate_expression.strip()
    and isinstance(new.surrogate_expression, str) and new.surrogate_expression.strip()
  ):
    return None, "EXPRESSION_ADOPTION_OR_REMOVAL"

  old_role, new_role = old.system_role or "", new.system_role or ""
  roles = {old_role, new_role}
  if roles & _ENTITY_IDENTITY_ROLES:
    if node.layer in {"rawcore", "bizcore"} and node.materialization_type in _MANAGED_TABLES:
      return "ROOT", "KNOWN_IDENTITY_CONTRACT_CHANGE"
    return "DEPENDENT", "DEPENDENT_IDENTITY_CHANGE"
  if "foreign_key" in roles:
    # Changing a downstream reference does not by itself prove a change of
    # the dataset's own entity identity or justify resetting its history.
    return "DEPENDENT", "DEPENDENT_IDENTITY_CHANGE"
  if (
    roles == {"row_hash"} and fields == {"surrogate_expression"}
    and old.is_system_managed and new.is_system_managed
  ):
    return "ROW_HASH", "IDENTITY_ROW_HASH_CHANGE"
  return None, "NON_IDENTITY_COLUMN_CONTRACT"


def propose_policy_identity_rebuild(
  *, graph: ControlledRebuildGraph, previous_state: ArchitectureState,
  current_state: ArchitectureState, policy,
  profile_name: str, target_system_short: str, scope_key: str,
  changed_dataset_keys, reset_history_dataset_keys=(),
) -> PolicyControlledRebuildProposal:
  assessment = assess_identity_rebuild_policy(
    graph=graph, previous_state=previous_state, current_state=current_state, policy=policy,
  )
  return _propose_assessed_identity_rebuild(
    graph=graph, assessment=assessment, changed_dataset_keys=changed_dataset_keys,
    reset_history_dataset_keys=reset_history_dataset_keys, profile_name=profile_name,
    target_system_short=target_system_short, scope_key=scope_key,
  )


def _propose_assessed_identity_rebuild(
  *, graph, assessment, changed_dataset_keys, reset_history_dataset_keys=(),
  execution_scope_resolution=None, scoped_report_fingerprint=None, **context,
):
  if assessment.dependency_graph_fingerprint != graph.fingerprint:
    raise ValueError("Identity rebuild graph changed after policy assessment.")
  requested = _keys(changed_dataset_keys, "identity rebuild selection")
  candidates = set(assessment.candidate_root_dataset_keys)
  if not requested or not set(requested) <= candidates:
    raise ValueError("Select known identity rebuild candidates from the current policy assessment.")

  # A selected identity can lead to another independently changed identity
  # downstream (including its history companion). Such an identity must
  # participate explicitly as a root, not merely as a generic dependent.
  # Unrelated changes and unresolved prerequisite blockers are not included.
  roots = set(requested)
  while True:
    scope = resolve_identity_rebuild_scope(graph, changed_dataset_keys=roots)
    additional = candidates & set(scope.affected_dataset_keys) - roots
    if not additional:
      break
    roots.update(additional)
  proposal = propose_identity_rebuild(
    graph, changed_dataset_keys=tuple(sorted(roots)),
    reset_history_dataset_keys=reset_history_dataset_keys,
    architecture_fingerprint=assessment.architecture_fingerprint,
    baseline_fingerprint=assessment.baseline_fingerprint,
    report_fingerprint=scoped_report_fingerprint or assessment.report_fingerprint,
    execution_scope_resolution=execution_scope_resolution, **context,
  )
  affected, scoped = set(proposal.scope.affected_dataset_keys), set(proposal.plan.scope_dataset_keys)
  covered, remaining, outside = [], [], []
  for finding in assessment.findings:
    index = finding.decision_index
    if finding.dataset_key not in scoped:
      outside.append(index)
    elif (
      finding.dataset_key in affected
      and finding.disposition in {"IDENTITY_ROOT", "RELATED_REBUILD"}
      and roots.intersection(finding.related_root_dataset_keys)
    ):
      covered.append(index)
    else:
      remaining.append(index)
  return PolicyControlledRebuildProposal(
    assessment=assessment, rebuild_proposal=proposal, requested_dataset_keys=requested,
    rebuild_candidate_decision_indexes=tuple(covered),
    remaining_scope_blocker_indexes=tuple(remaining),
    outside_scope_blocker_indexes=tuple(outside),
  )
