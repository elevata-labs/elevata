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

from collections import defaultdict, deque
from dataclasses import dataclass
import hashlib
import json

from .controlled_rebuild_planning import ControlledRebuildProposal
from .controlled_rebuild_scope import ControlledRebuildGraph
from .execution_impact import ExecutionImpactSelection


class ControlledRebuildExecutionSelectionError(ValueError):
  """The proposed actions cannot be mapped to the existing execution contract."""


@dataclass(frozen=True)
class ControlledRebuildExecutionSelection:
  """Exact effective decisions for the existing executor, in its existing order.

  The original impact selection remains intact as architecture evidence.
  Effective decisions are separate from that evidence and bound to the
  rebuild proposal. A FULL_EXTRACT still requires the RAW coverage gate;
  RESET_HISTORY still requires its explicit physical reset operation.
  This artifact is not an execution permit.
  """

  proposal_fingerprint: str
  original_selection: ExecutionImpactSelection
  original_merge_delete_dataset_keys: tuple[str, ...]
  effective_dataset_decisions: tuple[tuple[str, str], ...]
  merge_delete_dataset_keys: tuple[str, ...]
  recreate_view_dataset_keys: tuple[str, ...]
  dependent_views_outside_scope: tuple[str, ...]

  @property
  def effective_decisions_by_key(self):
    return dict(self.effective_dataset_decisions)

  def fingerprint_payload(self):
    return {
      "artifact_type": "controlled_rebuild_execution_selection",
      "artifact_version": 1,
      "proposal_fingerprint": self.proposal_fingerprint,
      "original_selection": self.original_selection.to_dict(),
      "original_merge_delete_dataset_keys": list(self.original_merge_delete_dataset_keys),
      "effective_dataset_decisions": [
        {"dataset_key": key, "decision": decision}
        for key, decision in self.effective_dataset_decisions
      ],
      "merge_delete_dataset_keys": list(self.merge_delete_dataset_keys),
      "recreate_view_dataset_keys": list(self.recreate_view_dataset_keys),
      "dependent_views_outside_scope": list(self.dependent_views_outside_scope),
    }

  @property
  def fingerprint(self):
    payload = json.dumps(self.fingerprint_payload(), sort_keys=True,
                         ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()

  def to_dict(self):
    return {**self.fingerprint_payload(), "selection_fingerprint": self.fingerprint}


def build_controlled_rebuild_execution_selection(
  *, proposal, graph, original_selection, original_merge_delete_dataset_keys,
):
  """Translate only the confirmed operational strategy to existing decisions.

  Never replace BLOCKED/REVALIDATE with runnable decisions: the original
  selection must already be an executable, ordered ExecutionImpactSelection.
  Ordinary configured decisions remain unchanged except for views that must
  be recreated after a planned table reload. No tasks are added or reordered.
  """
  if (not isinstance(proposal, ControlledRebuildProposal)
      or proposal.plan.intent not in {"ON_DEMAND_INITIAL_LOAD", "IDENTITY_REBUILD"}):
    raise ControlledRebuildExecutionSelectionError("Expected a scoped rebuild proposal.")
  identity = proposal.plan.intent == "IDENTITY_REBUILD"
  if not isinstance(graph, ControlledRebuildGraph) or graph.fingerprint != proposal.plan.dependency_graph_fingerprint:
    raise ControlledRebuildExecutionSelectionError("Controlled Rebuild dependency graph changed.")
  if not isinstance(original_selection, ExecutionImpactSelection):
    raise ControlledRebuildExecutionSelectionError("Expected the original executable Execution Impact Selection.")
  plan = proposal.plan
  binding = plan.execution_scope_binding
  if identity and binding is None:
    raise ControlledRebuildExecutionSelectionError("Identity Rebuild requires a bound operational execution scope.")
  if binding is None or original_selection.dataset_keys != binding.execution_dataset_keys:
    raise ControlledRebuildExecutionSelectionError("Controlled Rebuild requires the original execution order.")
  order = binding.execution_dataset_keys
  nodes = graph.by_key
  actions = {action.dataset_key: action.kind for action in plan.actions}
  provisions = {item.dataset_key: item.provision for item in proposal.coverage_requirements}
  if (set(actions) != set(order) or not set(order) <= set(nodes)
      or len(provisions) != len(proposal.coverage_requirements)
      or set(provisions) != set(plan.full_coverage_required_dataset_keys)):
    raise ControlledRebuildExecutionSelectionError("Controlled Rebuild actions or coverage do not match the execution scope.")
  original_decisions = original_selection.decisions_by_key
  effective = dict(original_decisions)
  if isinstance(original_merge_delete_dataset_keys, (str, bytes)):
    raise ControlledRebuildExecutionSelectionError("Expected the original merge delete scope.")
  original_delete = tuple(original_merge_delete_dataset_keys)
  if (len(set(original_delete)) != len(original_delete) or not set(original_delete) <= set(order)
      or any(effective[key] != "INCREMENTAL_EXECUTE"
             or nodes[key].layer not in {"rawcore", "bizcore"}
             or nodes[key].incremental_strategy != "merge" for key in original_delete)):
    raise ControlledRebuildExecutionSelectionError("Original merge delete scope is inconsistent with the impact selection.")

  for key in order:
    node, action = nodes[key], actions[key]
    if action == "FULL_REBUILD":
      if (node.layer not in {"rawcore", "bizcore"}
          or (not node.incremental_table and not (
            identity and node.materialization_type in {"table", "incremental"} and not node.is_history
          ))
          or provisions.get(key) != "DERIVED"):
        raise ControlledRebuildExecutionSelectionError(f"Invalid operational full rebuild: {key}.")
      effective[key] = "FULL_REBUILD"
    elif action == "RECREATE_VIEW" and identity:
      if node.materialization_type != "view" or provisions.get(key) != "DERIVED":
        raise ControlledRebuildExecutionSelectionError(f"Invalid identity view recreation: {key}.")
      effective[key] = "FULL_REBUILD"
    elif action == "FULL_EXTRACT":
      if (node.layer != "raw" or node.materialization_type != "table"
          or provisions.get(key) != "FULL_EXTRACTION"):
        raise ControlledRebuildExecutionSelectionError(f"Invalid full extraction: {key}.")
      # Extraction mode is separate from target load strategy; retain the
      # normal RAW runtime decision, except that a fresh read cannot be reused.
      if effective[key] == "REUSE":
        effective[key] = "INCREMENTAL_EXECUTE"
    elif action in {"PRESERVE_HISTORY", "RESET_HISTORY"}:
      if not node.is_history:
        raise ControlledRebuildExecutionSelectionError(f"Invalid history action: {key}.")
      # The dedicated SCD2 renderer must run, including after an explicitly
      # confirmed reset. Never encode a history reset as generic FULL_REBUILD.
      if action == "RESET_HISTORY" or effective[key] == "REUSE":
        effective[key] = "INCREMENTAL_EXECUTE"
    elif action == "CONFIGURED_LOAD":
      if node.is_history:
        raise ControlledRebuildExecutionSelectionError(f"History requires an explicit preserve or reset action: {key}.")
      if node.incremental_table and effective[key] == "FULL_REBUILD":
        # An ordinary impact-plan rebuild of an incremental table does not
        # itself prove complete input. The user must explicitly include that
        # override in this controlled request; never silently rebuild it
        # from a configured delta (nor silently weaken the impact decision).
        raise ControlledRebuildExecutionSelectionError(
          f"Incremental dataset {key} has an unselected FULL_REBUILD impact decision. "
          "Review the architecture change and select its complete initial-load path."
        )
      if effective[key] == "REUSE" and provisions.get(key) in {
        "DERIVED", "CONFIGURED_SOURCE_READ", "CONFIGURED_MATERIALIZATION",
      }:
        if node.materialization_type == "view" or node.layer == "raw":
          effective[key] = "INCREMENTAL_EXECUTE"
        else:
          # Reusing a table cannot establish evidence of a configured
          # processing step. Do not invent its merge/delete policy.
          raise ControlledRebuildExecutionSelectionError(f"Required materialized input has a reuse decision: {key}.")
    else:
      raise ControlledRebuildExecutionSelectionError(f"Unsupported operational action: {action}.")

  # Full table refresh, explicit history reset and RAW landing may remove managed dependent views.
  # A view that belongs to the existing execution scope must be recreated,
  # not physically probed as REUSE after its upstream table was replaced.
  # Scope-external modeled views are reported, never implicitly scheduled;
  # the existing dialect/catalog dependency guard still decides whether
  # the physical table can safely be replaced.
  reload_tables = {
    key for key in order
    if nodes[key].materialization_type in {"table", "incremental"}
    and not nodes[key].generated_calendar
    and (actions[key] == "RESET_HISTORY" or (
      not nodes[key].is_history
      and ((nodes[key].layer == "raw" and effective[key] != "REUSE")
           or effective[key] == "FULL_REBUILD")
    ))
  }
  adjacency = defaultdict(set)
  for edge in graph.edges:
    if edge.kind in {"lineage", "source_readiness"}:
      adjacency[edge.upstream_dataset_key].add(edge.downstream_dataset_key)
  position = {key: i for i, key in enumerate(order)}
  pending = deque(sorted(reload_tables))
  visited = set(reload_tables)
  required_views = set()
  outside = set()
  while pending:
    parent = pending.popleft()
    for key in sorted(adjacency[parent]):
      if nodes[key].materialization_type != "view":
        continue
      if key in position:
        if parent in position and position[key] <= position[parent]:
          raise ControlledRebuildExecutionSelectionError(f"Dependent view is ordered before its reload input: {key}.")
        required_views.add(key)
      else:
        outside.add(key)
      if key not in visited:
        visited.add(key)
        pending.append(key)
  for key in required_views:
    if original_decisions[key] == "REUSE":
      # Match the existing impact propagation convention for a virtual
      # materialization following a full upstream rebuild.
      effective[key] = "FULL_REBUILD"

  # Explicit FULL_REBUILD uses the existing full load plan with merge
  # deletes disabled. No other dataset gains a delete operation.
  delete_keys = set(original_delete) - {
    key for key, decision in effective.items() if decision == "FULL_REBUILD"
  }
  return ControlledRebuildExecutionSelection(
    proposal_fingerprint=proposal.fingerprint, original_selection=original_selection,
    original_merge_delete_dataset_keys=tuple(key for key in order if key in original_delete),
    effective_dataset_decisions=tuple((key, effective[key]) for key in order),
    merge_delete_dataset_keys=tuple(key for key in order if key in delete_keys),
    recreate_view_dataset_keys=tuple(key for key in order if key in required_views),
    dependent_views_outside_scope=tuple(sorted(outside)),
  )


def require_current_rebuild_execution_selection(
  selection, *, proposal, graph, original_selection, original_merge_delete_dataset_keys,
):
  """Reject changed action mapping, ordered impact decisions or delete scope."""
  current = build_controlled_rebuild_execution_selection(
    proposal=proposal, graph=graph, original_selection=original_selection,
    original_merge_delete_dataset_keys=original_merge_delete_dataset_keys,
  )
  if not isinstance(selection, ControlledRebuildExecutionSelection) or selection != current:
    raise ControlledRebuildExecutionSelectionError("Controlled Rebuild effective execution selection changed.")
  return current
