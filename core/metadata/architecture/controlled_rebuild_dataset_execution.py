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

from collections import defaultdict
from dataclasses import asdict, dataclass
import uuid

from .controlled_rebuild_history_reset import (
  ControlledRebuildHistoryResetError, HistoryResetPreparation, prepare_history_resets, require_reset_target,
)
from .controlled_rebuild_raw_execution import ControlledRebuildRawExecution, ControlledRebuildRawExecutionError
from .controlled_rebuild_review import (
  ControlledRebuildReview, require_current_rebuild_confirmation,
)


class ControlledRebuildDatasetExecutionError(ValueError):
  """A controlled dataset step cannot safely execute or supply coverage."""


def _key(td):
  return f"{td.target_schema.short_name}.{td.target_dataset_name}"


@dataclass(frozen=True)
class HistoryResetEvidence:
  dataset_key: str
  base_dataset_key: str
  base_load_run_id: str
  batch_run_id: str
  load_run_id: str
  contract_fingerprint: str
  status: str
  operation: str = "DROP_CREATE"

  def to_dict(self):
    return asdict(self)


class ControlledRebuildDatasetExecution:
  """Run-local guard around the existing executor's single-dataset callback.

  The ordinary executor still schedules every task and interprets unsuccessful
  outcomes. Coverage is based on actual successful steps, not row-count
  equality across transformations. Fresh RAW/retained checks remain owned by
  the existing raw gate. No SQL or extra work is invoked for ordinary loads.
  All evidence assumes the existing exclusive target-run coordination.
  """

  @classmethod
  def from_current_metadata(
    cls, *, review, expected_review_fingerprint, confirmed_history_reset_dataset_keys,
    graph, execution_scope_resolution, current_state, profile, target_system, engine, batch_run_id,
  ):
    from .service import ArchitectureStateService
    from .physical_state import verify_reconciliation_structure

    require_current_rebuild_confirmation(
      review, expected_review_fingerprint=expected_review_fingerprint,
      confirmed_history_reset_dataset_keys=confirmed_history_reset_dataset_keys,
    )
    proposal = review.proposal
    current_history = prepare_history_resets(proposal=proposal, graph=graph, current_state=current_state)
    raw = ControlledRebuildRawExecution.from_current_metadata(
      proposal=proposal, graph=graph, preparation=review.source_preparation,
      retained_preparation=review.retained_preparation,
      profile=profile, target_system=target_system, engine=engine, batch_run_id=batch_run_id,
      execution_scope_resolution=execution_scope_resolution,
    )
    from functools import partial
    from .paths import ArchitectureArtifactContext
    from .store import ArchitectureStateStore
    state_store = ArchitectureStateStore(context=ArchitectureArtifactContext(profile.name, target_system.short_name))
    service = ArchitectureStateService()
    service.state_store = state_store
    return cls(
      review=review, graph=graph, current_history_preparation=current_history, raw_execution=raw,
      profile=profile, target_system=target_system, engine=engine, batch_run_id=batch_run_id,
      state_reader=service.build_dataset_state,
      verify_structure=partial(verify_reconciliation_structure, state_store=state_store),
    )

  def __init__(
    self, *, review, graph, current_history_preparation, raw_execution, profile, target_system,
    engine, batch_run_id, state_reader, verify_structure,
  ):
    if not isinstance(review, ControlledRebuildReview) or not review.can_confirm:
      raise ControlledRebuildDatasetExecutionError("Expected the current confirmed operational review.")
    proposal = review.proposal
    if ((proposal.plan.intent == "IDENTITY_REBUILD" and not review.identity_policy_authorization)
        or proposal.plan.execution_scope_binding is None
        or proposal.plan.dependency_graph_fingerprint != graph.fingerprint
        or not isinstance(raw_execution, ControlledRebuildRawExecution)
        or raw_execution.proposal_fingerprint != proposal.fingerprint
        or not isinstance(current_history_preparation, HistoryResetPreparation)
        or current_history_preparation != review.history_reset_preparation):
      raise ControlledRebuildDatasetExecutionError("Controlled Rebuild execution evidence changed.")
    raw_execution.check_context(profile=profile, target_system=target_system, engine=engine, batch_run_id=batch_run_id)
    self.raw_execution = raw_execution
    self._engine = engine
    self._batch_run_id = batch_run_id
    self._profile = profile
    self._target_system = target_system
    self._state_reader = state_reader
    self._verify_structure = verify_structure
    self._actions = {action.dataset_key: action.kind for action in proposal.plan.actions}
    self._decisions = review.execution_selection.effective_decisions_by_key
    self._execution_dataset_keys = frozenset(review.execution_selection.original_selection.dataset_keys)
    if (review.execution_selection.proposal_fingerprint != proposal.fingerprint
        or set(self._decisions) != set(self._actions)):
      raise ControlledRebuildDatasetExecutionError("Controlled Rebuild effective decisions changed.")
    self._reset_contracts = {contract.history.dataset_key: contract for contract in current_history_preparation.reset_contracts}
    if set(self._reset_contracts) != set(proposal.plan.history_reset_dataset_keys):
      raise ControlledRebuildDatasetExecutionError("History reset coverage changed.")
    self._bound_targets = {}
    for contract in self._reset_contracts.values():
      for target in (contract.history, contract.base):
        if target.dataset_key in self._bound_targets and self._bound_targets[target.dataset_key] != target:
          raise ControlledRebuildDatasetExecutionError("Conflicting history reset target binding.")
        self._bound_targets[target.dataset_key] = target

    provisions = {item.dataset_key: item.provision for item in proposal.coverage_requirements}
    if set(provisions.values()) & {"UNRESOLVED", "EXTERNAL"}:
      raise ControlledRebuildDatasetExecutionError("Controlled Rebuild has unqualified input coverage.")
    self._required = set(proposal.required_execution_dataset_keys)
    self._fresh_raw = {
      key for key, provision in provisions.items() if provision in {"FULL_EXTRACTION", "CONFIGURED_SOURCE_READ"}
    }
    if not self._required <= set(self._actions):
      raise ControlledRebuildDatasetExecutionError("Required coverage is outside executed actions.")
    retained = {key for key, provision in provisions.items() if provision in {"RETAINED_SNAPSHOT", "RETAINED_HISTORY"}}
    boundaries = retained | {key for key, provision in provisions.items() if provision == "CONFIGURED_MATERIALIZATION"}
    incoming = defaultdict(set)
    for edge in graph.edges:
      if edge.kind in {"lineage", "history", "source_readiness"}:
        incoming[edge.downstream_dataset_key].add(edge.upstream_dataset_key)
    self._prerequisites = {}
    for key in self._actions:
      required = set()
      visited = {key}
      pending = list(incoming[key])
      while pending:
        parent = pending.pop()
        if parent in visited:
          continue
        visited.add(parent)
        if parent in self._required:
          required.add(parent)
        if parent in boundaries or parent in self._fresh_raw or parent not in self._actions:
          continue
        pending.extend(incoming[parent])
      if key in self._reset_contracts:
        required.add(self._reset_contracts[key].base.dataset_key)
      self._prerequisites[key] = frozenset(required)
    order = proposal.plan.execution_scope_binding.execution_dataset_keys
    position = {key: i for i, key in enumerate(order)}
    if any(position[parent] >= position[key] for key, parents in self._prerequisites.items() for parent in parents):
      raise ControlledRebuildDatasetExecutionError("Required rebuild coverage is not ordered before its consumer.")
    self._completed = {}
    self._active = None
    self._checked = False
    self._reset_attempted = set()
    self._reset_evidence = {}

  def _failure(self, key, load_run_id, exc):
    return {"dataset": key, "status": "error", "kind": "preflight", "load_run_id": load_run_id,
            "status_reason": "controlled_rebuild_dataset_validation", "message": str(exc)}

  def _check_bound_target(self, target):
    contract = self._bound_targets.get(_key(target))
    if contract is not None:
      require_reset_target(contract, target=target, state=self._state_reader(target))

  def run_dataset(self, *, target_dataset, impact_decision, load_run_id, run):
    """Invoke one existing dataset step and record its actual final outcome.

    The caller invokes this inside the ordinary executor callback. The
    supplied run(load_run_id) performs the existing loader and post-processing.
    A required skipped/failed step can never release a destructive consumer.
    """
    key = _key(target_dataset)
    load_run_id = load_run_id or str(uuid.uuid4())
    if self._active is not None:
      raise ControlledRebuildDatasetExecutionError("Nested controlled dataset execution is not supported.")
    if key not in self._actions or impact_decision != self._decisions.get(key):
      return self._failure(key, load_run_id, "Dataset action or effective decision changed.")
    self._completed.pop(key, None)
    if key in self._reset_attempted:
      return {**self._failure(key, load_run_id, "History reset was already attempted; review the target before retrying."),
              "history_reset": self._reset_evidence[key].to_dict()}
    missing = self._prerequisites[key] - self._completed.keys()
    if missing:
      return self._failure(key, load_run_id, "Required rebuild inputs did not complete successfully: " + ", ".join(sorted(missing)))
    try:
      self.raw_execution.require_raw_inputs(key)
      self._check_bound_target(target_dataset)
    except ValueError as exc:
      return self._failure(key, load_run_id, exc)
    self._active = (key, load_run_id, impact_decision)
    self._checked = False
    try:
      try:
        result = run(load_run_id)
      except ValueError as exc:
        # A controlled guard rejection must be a failed step, not a retry or
        # a benign skipped outcome. An attempted reset is never retried.
        if isinstance(exc, (ControlledRebuildDatasetExecutionError, ControlledRebuildHistoryResetError,
                            ControlledRebuildRawExecutionError)) or key in self._reset_attempted:
          result = self._failure(key, load_run_id, exc)
        else:
          raise
      except Exception as exc:
        if key not in self._reset_attempted:
          raise
        result = self._failure(key, load_run_id, exc)
      if not isinstance(result, dict):
        result = self._failure(key, load_run_id, "Controlled dataset returned no execution outcome.")
      success = result.get("status") == "success"
      if success and (not self._checked or result.get("dataset") != key or result.get("load_run_id") != load_run_id):
        result = self._failure(key, load_run_id, "Controlled dataset outcome does not match the current attempt.")
        success = False
      if success and key in self._fresh_raw:
        evidence = self.raw_execution.evidence_for(key)
        if evidence is None or evidence.load_run_id != load_run_id:
          result = self._failure(key, load_run_id, "Current full RAW coverage evidence is missing.")
          success = False
      if success and key in self._reset_contracts:
        evidence = self._reset_evidence.get(key)
        if evidence is None or evidence.status != "cleared":
          result = self._failure(key, load_run_id, "Explicit history reset did not complete.")
          success = False
      if (not success and (key in self._required or key in self._reset_contracts or result.get("status") == "blocked")
          and result.get("status") != "error"):
        result = self._failure(key, load_run_id, result.get("message") or "Required coverage step did not succeed.")
      if success:
        self._completed[key] = load_run_id
      if key in self._reset_evidence:
        result = {**result, "history_reset": self._reset_evidence[key].to_dict()}
      return {**result, "controlled_rebuild_action": self._actions[key]}
    finally:
      self._active = None
      self._checked = False

  def require_complete(self):
    """Before batch success, require all planned coverage and explicit resets."""
    missing = (self._required | set(self._reset_contracts)) - self._completed.keys()
    if self._active is not None or missing:
      raise ControlledRebuildDatasetExecutionError(
        "Controlled Rebuild has incomplete dataset coverage: " + ", ".join(sorted(missing))
      )

  def check_active_attempt(self, *, target_dataset, load_run_id, impact_decision, profile, target_system, engine, batch_run_id):
    """Called by the existing single-dataset loader immediately before work."""
    key = _key(target_dataset)
    if self._active != (key, load_run_id, impact_decision):
      raise ControlledRebuildDatasetExecutionError("Controlled dataset attempt does not match the existing runner.")
    self.raw_execution.check_context(profile=profile, target_system=target_system, engine=engine, batch_run_id=batch_run_id)
    try:
      self._check_bound_target(target_dataset)
    except ValueError as exc:
      raise ControlledRebuildDatasetExecutionError(str(exc)) from exc
    self._checked = True

  def requires_history_reset(self, dataset_key):
    return dataset_key in self._reset_contracts

  def reset_history_before_load(self, *, target_dataset, load_run_id, dialect, engine, resolve_base, recreate_table):
    """Recreate only the planned, confirmed history, then prove it is empty.

    Called after the existing loader has rendered/bound executable SCD2 SQL
    and performed its ordinary materialization and schema checks. Reuse its
    scoped DROP/CREATE path; never cascade, fall back to deletion or retry.
    """
    key = _key(target_dataset)
    contract = self._reset_contracts.get(key)
    if (contract is None or self._active is None or self._active[:2] != (key, load_run_id)
        or not self._checked or engine is not self._engine or key in self._reset_attempted):
      raise ControlledRebuildDatasetExecutionError("Unplanned or repeated history reset.")
    base_load_id = self._completed.get(contract.base.dataset_key)
    if not base_load_id:
      raise ControlledRebuildDatasetExecutionError("History reset requires the successfully completed full base.")
    # Revalidate the canonical base and history immediately before recreation.
    history_state = self._state_reader(target_dataset)
    require_reset_target(contract.history, target=target_dataset, state=history_state)
    base = resolve_base(target_dataset)
    require_reset_target(contract.base, target=base, state=self._state_reader(base))
    self.raw_execution.require_raw_inputs(key)
    # The ordinary schema guard can be best-effort on some dialects. A
    # destructive history reset requires positive catalog evidence of the
    # actual managed base and history tables, never an updatable view.
    try:
      for target in (base, target_dataset):
        self._verify_structure(target_dataset=target, dialect=dialect, exec_engine=engine)
    except Exception as exc:
      raise ControlledRebuildDatasetExecutionError(f"History reset physical verification failed: {exc}") from exc
    probe_col = next((col.column_name for col in history_state.column_states if col.active), None)
    if not probe_col:
      raise ControlledRebuildDatasetExecutionError("History reset requires a physical column for its empty-table probe.")
    probe_sql = dialect.render_quality_row_presence_statement(
      schema_name=contract.history.schema_name, table_name=contract.history.table_name, probe_column=probe_col,
    )
    if not isinstance(probe_sql, str) or not probe_sql.strip():
      raise ControlledRebuildDatasetExecutionError("Dialect cannot render the history empty-table probe.")
    if not callable(recreate_table):
      raise ControlledRebuildDatasetExecutionError("History reset requires the scoped table recreation path.")
    if not callable(getattr(engine, "execute", None)) or not callable(getattr(engine, "fetch_all", None)):
      raise ControlledRebuildDatasetExecutionError("History reset requires target execution and read-only probe support.")
    self._reset_attempted.add(key)
    evidence = HistoryResetEvidence(key, contract.base.dataset_key, base_load_id,
                                   self._batch_run_id, load_run_id, contract.fingerprint, "attempted_unverified")
    self._reset_evidence[key] = evidence
    recreate_table(
      target_dataset=target_dataset, execution_dataset_keys=set(self._execution_dataset_keys),
    )
    try:
      self._verify_structure(target_dataset=target_dataset, dialect=dialect, exec_engine=engine)
    except Exception as exc:
      raise ControlledRebuildDatasetExecutionError(f"History reset recreation verification failed: {exc}") from exc
    rows = engine.fetch_all(probe_sql)
    if not isinstance(rows, (list, tuple)) or rows:
      raise ControlledRebuildDatasetExecutionError("History table could not be verified empty after reset.")
    self._reset_evidence[key] = HistoryResetEvidence(
      key, contract.base.dataset_key, base_load_id, self._batch_run_id, load_run_id, contract.fingerprint, "cleared",
    )
