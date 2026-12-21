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

from dataclasses import dataclass

from .controlled_rebuild import RebuildExecutionScopeBinding
from .controlled_rebuild_dataset_execution import (
  ControlledRebuildDatasetExecution, ControlledRebuildDatasetExecutionError,
)
from .controlled_rebuild_execution_selection import require_current_rebuild_execution_selection
from .controlled_rebuild_review import (
  ControlledRebuildReview, ControlledRebuildReviewError, require_current_rebuild_confirmation,
)
from .controlled_rebuild_scope import build_controlled_rebuild_graph
from .state import ArchitectureState


@dataclass(frozen=True)
class ControlledRebuildBatchRequest:
  """Internal handoff of the freshly confirmed Architecture Control review.

  The existing control service must rebuild and confirm the review before
  supplying this object. It is not a CLI option, persisted permit or second
  execution scope. The actual command independently binds its normal scope,
  original impact selection, current state and runtime input evidence.
  """

  review: ControlledRebuildReview
  expected_review_fingerprint: str
  confirmed_history_reset_dataset_keys: tuple[str, ...] = ()

  def require_selection(
    self, *, scope_key, execution_scope_resolution, original_selection,
    original_merge_delete_dataset_keys, profile, target_system,
  ):
    require_current_rebuild_confirmation(
      self.review, expected_review_fingerprint=self.expected_review_fingerprint,
      confirmed_history_reset_dataset_keys=self.confirmed_history_reset_dataset_keys,
    )
    plan = self.review.proposal.plan
    selection = self.review.execution_selection
    binding = RebuildExecutionScopeBinding.from_resolution(execution_scope_resolution)
    if (plan.scope_key != scope_key or plan.execution_scope_binding != binding
        or plan.profile_name != getattr(profile, "name", None)
        or plan.target_system_short != getattr(target_system, "short_name", None)):
      raise ControlledRebuildReviewError("Controlled Rebuild scope or target runtime changed.")
    if (selection.original_selection != original_selection
        or original_merge_delete_dataset_keys is None
        or set(selection.original_merge_delete_dataset_keys) != set(original_merge_delete_dataset_keys)):
      raise ControlledRebuildReviewError("Controlled Rebuild original execution selection or merge delete scope changed.")
    return selection

  def prepare_runtime(
    self, *, current_state, previous_state, scope_key, execution_scope_resolution,
    original_selection, original_merge_delete_dataset_keys, profile, target_system, engine, batch_run_id,
  ):
    """Before any dataset step, recheck metadata, baseline and input coverage."""
    selection = self.require_selection(
      scope_key=scope_key, execution_scope_resolution=execution_scope_resolution,
      original_selection=original_selection,
      original_merge_delete_dataset_keys=original_merge_delete_dataset_keys,
      profile=profile, target_system=target_system,
    )
    proposal = self.review.proposal
    plan = proposal.plan
    if (not isinstance(current_state, ArchitectureState) or not isinstance(previous_state, ArchitectureState)
        or current_state.fingerprint != plan.architecture_fingerprint
        or previous_state.fingerprint != plan.baseline_fingerprint):
      raise ControlledRebuildReviewError("Controlled Rebuild architecture state or applied baseline changed.")
    graph = build_controlled_rebuild_graph(current_state=current_state)
    require_current_rebuild_execution_selection(
      selection, proposal=proposal, graph=graph, original_selection=original_selection,
      original_merge_delete_dataset_keys=original_merge_delete_dataset_keys,
    )
    return ControlledRebuildDatasetExecution.from_current_metadata(
      review=self.review, expected_review_fingerprint=self.expected_review_fingerprint,
      confirmed_history_reset_dataset_keys=self.confirmed_history_reset_dataset_keys,
      graph=graph, execution_scope_resolution=execution_scope_resolution, current_state=current_state,
      profile=profile, target_system=target_system, engine=engine, batch_run_id=batch_run_id,
    )


def wrap_controlled_rebuild_dataset_runner(*, runtime, run_dataset_fn):
  """Use the ordinary executor callback and record its entire actual outcome."""
  def run(*, target_dataset, load_run_id, impact_decision=None, **kwargs):
    return runtime.run_dataset(
      target_dataset=target_dataset, load_run_id=load_run_id, impact_decision=impact_decision,
      run=lambda current_load_run_id: run_dataset_fn(
        target_dataset=target_dataset, load_run_id=current_load_run_id,
        impact_decision=impact_decision, **kwargs,
      ),
    )
  return run


def require_controlled_rebuild_outcomes(outcomes, review):
  """Bind the returned command outcomes to the reviewed effective decisions.

  Physical completeness and failure handling remain the batch executor's
  responsibility. This checks only the collected audit metadata (no target
  queries), so a successful service record cannot omit required evidence.
  """
  if (not all(isinstance(item, dict) for item in outcomes)
      or tuple((item.get("dataset"), item.get("impact_decision")) for item in outcomes)
         != review.execution_selection.effective_dataset_decisions
      or any(item.get("status") not in {"success", "skipped"} for item in outcomes)):
    raise ControlledRebuildDatasetExecutionError("Controlled Rebuild did not return the complete reviewed execution outcomes.")

  by_key = {item["dataset"]: item for item in outcomes}
  required = review.proposal.required_execution_dataset_keys | set(review.proposal.plan.history_reset_dataset_keys)
  planned_actions = {item.dataset_key: item.kind for item in review.proposal.plan.actions}
  for key in sorted(required):
    outcome = by_key.get(key, {})
    if (outcome.get("status") != "success"
        or outcome.get("controlled_rebuild_action") != planned_actions[key]
        or not outcome.get("load_run_id")):
      raise ControlledRebuildDatasetExecutionError(f"Controlled Rebuild did not return a successful audited outcome for {key}.")

  for contract in review.source_preparation.raw_contracts:
    row = by_key[contract.dataset_key]
    evidence = row.get("raw_rebuild_coverage")
    if (not isinstance(evidence, dict) or evidence.get("dataset_key") != contract.dataset_key
        or evidence.get("contract_fingerprint") != contract.fingerprint
        or evidence.get("load_run_id") != row["load_run_id"]):
      raise ControlledRebuildDatasetExecutionError(f"Controlled Rebuild did not return the verified RAW evidence for {contract.dataset_key}.")

  for contract in review.history_reset_preparation.reset_contracts:
    key = contract.history.dataset_key
    row = by_key[key]
    evidence = row.get("history_reset")
    if (not isinstance(evidence, dict) or evidence.get("dataset_key") != key
        or evidence.get("contract_fingerprint") != contract.fingerprint
        or evidence.get("load_run_id") != row["load_run_id"]
        or evidence.get("base_load_run_id") != by_key[contract.base.dataset_key].get("load_run_id")
        or evidence.get("operation") != "DROP_CREATE" or evidence.get("status") != "cleared"):
      raise ControlledRebuildDatasetExecutionError(f"Controlled Rebuild did not return the verified history reset evidence for {key}.")
