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

from .controlled_rebuild import RebuildExecutionScopeBinding
from .controlled_rebuild_planning import ControlledRebuildProposal
from .controlled_rebuild_raw_validation import (
  validate_raw_source_coverage_contract, verify_completed_raw_for_rebuild,
)
from .controlled_rebuild_source_coverage import (
  RebuildSourceCoveragePreparation, prepare_rebuild_source_coverage,
)
from .controlled_rebuild_retained_coverage import (
  RetainedCoverageError, RetainedCoveragePreparation, VerifiedRetainedCoverage,
  retained_requirements, verify_retained_rebuild_coverage,
)


class ControlledRebuildRawExecutionError(ValueError):
  """Required rebuild input coverage has not been verified for this execution."""


def _dataset_key(td):
  return f"{td.target_schema.short_name}.{td.target_dataset_name}"


class ControlledRebuildRawExecution:
  """Run-local input validation for an explicitly controlled execution.

  Retained inputs must have been verified before this run is constructed.
  This is not a rebuild authorization or a complete data coverage check.
  The caller must first authorize the exact proposal, policies, physical
  operations and history choices, and coordinate exclusive use of the
  target throughout execution. Evidence is valid only within
  that execution, not across runs or concurrent target modifications.

  The existing loader supplies its actual native ingestion result. No
  separate extraction, retry, transaction, or dependency scheduler is
  implemented here. Completion is recorded only after the combined RAW
  count/provenance check has succeeded.
  """

  @classmethod
  def from_current_metadata(
    cls, *, proposal, graph, preparation, profile, target_system, engine, batch_run_id,
    retained_preparation=None, execution_scope_resolution=None,
  ):
    if proposal.plan.intent == "ON_DEMAND_INITIAL_LOAD" or proposal.plan.execution_scope_binding is not None:
      try:
        binding = RebuildExecutionScopeBinding.from_resolution(execution_scope_resolution)
      except ValueError as exc:
        raise ControlledRebuildRawExecutionError(str(exc)) from exc
      if binding != proposal.plan.execution_scope_binding:
        raise ControlledRebuildRawExecutionError("Controlled Rebuild execution scope changed after planning.")
    current = prepare_rebuild_source_coverage(proposal=proposal, graph=graph)
    if preparation != current or current.unresolved_source_requirements:
      raise ControlledRebuildRawExecutionError("Resolve current source coverage before execution.")
    retained_evidence = None
    if retained_requirements(proposal) or retained_preparation is not None:
      if not isinstance(retained_preparation, RetainedCoveragePreparation):
        raise ControlledRebuildRawExecutionError("Retained input preparation is required before execution.")
      try:
        retained_evidence = verify_retained_rebuild_coverage(
          proposal=proposal, preparation=retained_preparation, profile=profile,
          target_system=target_system, engine=engine, batch_run_id=batch_run_id,
        )
      except RetainedCoverageError as exc:
        raise ControlledRebuildRawExecutionError(str(exc)) from exc
    return cls(
      proposal=proposal, graph=graph, preparation=preparation, current_preparation=current,
      profile=profile, target_system=target_system, engine=engine, batch_run_id=batch_run_id,
      retained_evidence=retained_evidence,
    )

  def __init__(
    self, *, proposal, graph, preparation, current_preparation,
    profile, target_system, engine, batch_run_id, retained_evidence=None,
  ):
    if not isinstance(proposal, ControlledRebuildProposal):
      raise ControlledRebuildRawExecutionError("Expected the current Controlled Rebuild proposal.")
    if (not isinstance(preparation, RebuildSourceCoveragePreparation)
        or preparation != current_preparation
        or preparation.proposal_fingerprint != proposal.fingerprint
        or proposal.plan.dependency_graph_fingerprint != graph.fingerprint):
      raise ControlledRebuildRawExecutionError("Controlled Rebuild source preparation changed.")
    if preparation.unresolved_source_requirements:
      raise ControlledRebuildRawExecutionError("Resolve all source coverage requirements before execution.")

    plan = proposal.plan
    if plan.intent == "ON_DEMAND_INITIAL_LOAD" and plan.execution_scope_binding is None:
      raise ControlledRebuildRawExecutionError("Operational rebuild requires a resolved execution scope.")
    if (getattr(profile, "name", None) != plan.profile_name
        or getattr(target_system, "short_name", None) != plan.target_system_short
        or not isinstance(batch_run_id, str) or not batch_run_id.strip()):
      raise ControlledRebuildRawExecutionError("Controlled Rebuild execution context does not match the proposal.")
    if retained_requirements(proposal) or retained_evidence is not None:
      if not isinstance(retained_evidence, VerifiedRetainedCoverage):
        raise ControlledRebuildRawExecutionError("Retained input validation is required before execution.")
      try:
        retained_evidence.require_for_execution(
          proposal=proposal, profile=profile, target_system=target_system,
          engine=engine, batch_run_id=batch_run_id,
        )
      except RetainedCoverageError as exc:
        raise ControlledRebuildRawExecutionError(str(exc)) from exc
    self._retained_evidence = retained_evidence
    self._profile = profile
    self._target_system = target_system
    self._target_type = getattr(target_system, "type", None)
    self._engine = engine
    self._batch_run_id = batch_run_id
    self._proposal = proposal
    self._contracts = {contract.dataset_key: contract for contract in preparation.raw_contracts}
    self._actions = {action.dataset_key: action.kind for action in plan.actions}
    provisions = {item.dataset_key: item.provision for item in proposal.coverage_requirements}
    if (len(provisions) != len(proposal.coverage_requirements)
        or set(provisions) != set(plan.full_coverage_required_dataset_keys)):
      raise ControlledRebuildRawExecutionError("Controlled Rebuild coverage requirements do not match the plan.")
    expected_modes = {
      key: ("full" if provision == "FULL_EXTRACTION" else "configured")
      for key, provision in provisions.items()
      if key.startswith("raw.") and provision in {"FULL_EXTRACTION", "CONFIGURED_SOURCE_READ"}
    }
    if (len(self._contracts) != len(preparation.raw_contracts)
        or set(self._contracts) != set(expected_modes)
        or any(self._contracts[key].extraction_mode != mode for key, mode in expected_modes.items())
        or any(self._actions.get(key) != ("FULL_EXTRACT" if mode == "full" else "CONFIGURED_LOAD")
               for key, mode in expected_modes.items())
        or any(kind == "FULL_EXTRACT" and key not in self._contracts
               for key, kind in self._actions.items())):
      raise ControlledRebuildRawExecutionError("Fresh RAW contracts do not match the planned extraction actions.")
    if self._contracts and not callable(getattr(engine, "fetch_all", None)):
      raise ControlledRebuildRawExecutionError("Fresh RAW validation requires the target execution engine.")

    # Only the fresh RAW obligations are checked here. A retained input is
    # a boundary, and history uses the base/history dependency even when
    # that dependency is represented separately from ordinary lineage.
    incoming = defaultdict(set)
    for edge in graph.edges:
      if edge.kind in {"lineage", "history", "source_readiness"}:
        incoming[edge.downstream_dataset_key].add(edge.upstream_dataset_key)
    boundaries = {
      key for key, provision in provisions.items()
      if provision in {"RETAINED_SNAPSHOT", "RETAINED_HISTORY", "CONFIGURED_MATERIALIZATION", "EXTERNAL"}
    }
    nodes = graph.by_key
    self._raw_inputs = {}
    for key in self._actions:
      required = set()
      visited = {key}
      pending = list(incoming[key])
      while pending:
        parent = pending.pop()
        if parent in visited:
          continue
        visited.add(parent)
        if parent in self._contracts:
          required.add(parent)
          continue
        if parent in boundaries or (
          parent not in self._actions and nodes[parent].materialization_type in {"table", "incremental"}
        ):
          continue
        pending.extend(incoming[parent])
      self._raw_inputs[key] = frozenset(required)
    self._verified = {}
    self._attempted_load_run_ids = set()

  def check_context(self, *, profile, target_system, engine, batch_run_id):
    plan = self._proposal.plan
    if (profile is not self._profile or target_system is not self._target_system
        or engine is not self._engine or batch_run_id != self._batch_run_id
        or profile.name != plan.profile_name or target_system.short_name != plan.target_system_short
        or getattr(target_system, "type", None) != self._target_type):
      raise ControlledRebuildRawExecutionError("Controlled Rebuild RAW evidence belongs to another execution.")

  def require_raw_inputs(self, dataset_key):
    """Check the fresh RAW prerequisites before a planned step is invoked.

    No target query is performed here. The ordinary executor still owns
    dependency success/failure, including failures of intervening datasets.
    Retained coverage has already been checked before construction.
    Configured materializations rely on the ordinary executor's successful
    dependency processing; derived coverage must be handled by the complete runner.
    """
    if dataset_key not in self._actions:
      raise ControlledRebuildRawExecutionError(f"Dataset outside Controlled Rebuild actions: {dataset_key}.")
    missing = self._raw_inputs[dataset_key] - self._verified.keys()
    if missing:
      raise ControlledRebuildRawExecutionError(
        "Fresh RAW validation required before processing " + dataset_key + ": " + ", ".join(sorted(missing))
      )

  def raw_contract_for(self, target_dataset):
    key = _dataset_key(target_dataset)
    if not key.startswith("raw.") or self._actions.get(key) not in {"FULL_EXTRACT", "CONFIGURED_LOAD"}:
      raise ControlledRebuildRawExecutionError(f"RAW dataset outside Controlled Rebuild actions: {key}.")
    contract = self._contracts.get(key)
    if contract is not None and target_dataset.pk != contract.target_dataset_id:
      raise ControlledRebuildRawExecutionError("Controlled Rebuild RAW target identity changed.")
    return contract

  def begin_raw_attempt(self, target_dataset):
    # Also invalidate success if the command fails before native dispatch.
    self._verified.pop(_dataset_key(target_dataset), None)
    return self.raw_contract_for(target_dataset)

  @property
  def proposal_fingerprint(self):
    return self._proposal.fingerprint

  @property
  def retained_evidence(self):
    return self._retained_evidence

  def evidence_for(self, dataset_key):
    return self._verified.get(dataset_key)

  def execute_raw(
    self, *, source_dataset, target_dataset, load_run_id, dialect,
    ingest, reload_metadata,
  ):
    """Wrap exactly one existing native ingestion call for a fresh RAW input.

    The trusted command supplies the existing dispatcher via ingest(mode).
    Reload source/target metadata after ingestion before accepting evidence.
    An ingestion exception propagates normally; a validation failure is a
    controlled dataset error, not a second attempt to populate RAW.
    """
    key = _dataset_key(target_dataset)
    # Any new attempt invalidates previous success for this landing.
    self._verified.pop(key, None)
    contract = self.raw_contract_for(target_dataset)
    if contract is None:
      raise ControlledRebuildRawExecutionError("No fresh RAW contract for this dataset.")
    if (not isinstance(load_run_id, str) or not load_run_id.strip()
        or load_run_id in self._attempted_load_run_ids):
      raise ControlledRebuildRawExecutionError("Controlled Rebuild RAW attempts require a fresh load-run ID.")
    self._attempted_load_run_ids.add(load_run_id)
    try:
      validate_raw_source_coverage_contract(
        contract, source_dataset=source_dataset, target_dataset=target_dataset,
        extraction_mode=contract.extraction_mode,
      )
    except (ValueError, TypeError) as exc:
      raise ControlledRebuildRawExecutionError(f"RAW source contract is no longer valid for {key}: {exc}") from exc

    result = ingest(contract.extraction_mode)
    try:
      current_source, current_target = reload_metadata()
      verified = verify_completed_raw_for_rebuild(
        expected=contract, source_dataset=current_source, target_dataset=current_target,
        ingestion_result=result, profile_name=self._proposal.plan.profile_name,
        target_system_short=self._proposal.plan.target_system_short,
        batch_run_id=self._batch_run_id, load_run_id=load_run_id,
        dialect=dialect, engine=self._engine,
      )
    except Exception as exc:
      # No rollback, re-ingestion or propagation of a successful outcome.
      raise ControlledRebuildRawExecutionError(f"Fresh RAW validation failed for {key}: {exc}") from exc
    self._verified[key] = verified
    return result
