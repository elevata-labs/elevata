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

from dataclasses import asdict, dataclass, field
import hashlib
import json

from .controlled_rebuild_planning import ControlledRebuildProposal
from .state import ArchitectureState


_RETAINED_PROVISIONS = frozenset({"RETAINED_SNAPSHOT", "RETAINED_HISTORY"})
_PERSISTED_LAYERS = frozenset({"rawcore", "bizcore"})
_TABLES = frozenset({"table", "incremental"})


class RetainedCoverageError(ValueError):
  """A retained input cannot safely be used as the current rebuild extent."""


def _fingerprint(payload):
  canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
  return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def retained_requirements(proposal):
  return {
    item.dataset_key: item.provision
    for item in proposal.coverage_requirements if item.provision in _RETAINED_PROVISIONS
  }


@dataclass(frozen=True)
class RetainedInputContract:
  """An applied persisted input, not a proof of historical source completeness."""

  dataset_key: str
  provision: str
  target_dataset_id: int
  schema_name: str
  table_name: str
  materialization_type: str
  dataset_fingerprint: str

  @property
  def fingerprint(self):
    return _fingerprint(asdict(self))

  def to_dict(self):
    return {**asdict(self), "contract_fingerprint": self.fingerprint}


@dataclass(frozen=True, order=True)
class RetainedCoverageIssue:
  dataset_key: str
  code: str


@dataclass(frozen=True)
class RetainedCoveragePreparation:
  """Read-only metadata contract tied to the exact rebuild proposal."""

  proposal_fingerprint: str
  retained_contracts: tuple[RetainedInputContract, ...]
  unresolved_retained_requirements: tuple[RetainedCoverageIssue, ...]

  def fingerprint_payload(self):
    return {
      "artifact_type": "retained_rebuild_coverage_preparation",
      "artifact_version": 1,
      "proposal_fingerprint": self.proposal_fingerprint,
      "retained_contracts": [item.to_dict() for item in self.retained_contracts],
      "unresolved_retained_requirements": [asdict(item) for item in self.unresolved_retained_requirements],
    }

  @property
  def fingerprint(self):
    return _fingerprint(self.fingerprint_payload())

  def to_dict(self):
    return {**self.fingerprint_payload(), "preparation_fingerprint": self.fingerprint}


def _prepare(
  *, proposal, graph, current_state, recorded_state, targets_by_key, target_states_by_key,
):
  if not isinstance(proposal, ControlledRebuildProposal) or not isinstance(current_state, ArchitectureState):
    raise RetainedCoverageError("Expected the current Controlled Rebuild proposal and Architecture State.")
  plan = proposal.plan
  current = current_state.datasets_by_key
  requirements = proposal.coverage_requirements
  by_key = {item.dataset_key: item for item in requirements}
  keys = tuple(item.dataset_key for item in requirements)
  if (graph.fingerprint != plan.dependency_graph_fingerprint
      or len(keys) != len(set(keys)) or tuple(sorted(keys)) != plan.full_coverage_required_dataset_keys
      or set(graph.by_key) != set(current) or len(current) != len(current_state.datasets)
      or current_state.fingerprint != plan.architecture_fingerprint):
    raise RetainedCoverageError("Controlled Rebuild graph or current Architecture State changed.")
  retained = retained_requirements(proposal)
  if retained:
    # Only a persisted baseline is evidence of an applied contract. Physical
    # discovery alone must never establish this evidence.
    if not isinstance(recorded_state, ArchitectureState):
      return RetainedCoveragePreparation(
        proposal.fingerprint, (), tuple(
          RetainedCoverageIssue(key, "RECORDED_BASELINE_REQUIRED") for key in sorted(retained)
        ),
      )
    if (recorded_state.fingerprint != plan.baseline_fingerprint
        or len(recorded_state.datasets_by_key) != len(recorded_state.datasets)):
      raise RetainedCoverageError("Recorded Architecture State changed after rebuild planning.")
  recorded = recorded_state.datasets_by_key if isinstance(recorded_state, ArchitectureState) else {}
  nodes = graph.by_key
  actions = {action.dataset_key: action.kind for action in plan.actions}
  contracts, issues = [], []

  for key, provision in sorted(retained.items()):
    node, desired = nodes[key], current[key]
    item = by_key[key]
    if item.source_dataset_ids != tuple(source.source_dataset_id for source in node.source_inputs):
      raise RetainedCoverageError("Retained coverage requirement does not match the current graph.")
    if node.layer not in _PERSISTED_LAYERS or node.materialization_type not in _TABLES:
      # RAW and STAGE may contain only a recent delta. Views and external
      # objects are not persisted managed coverage boundaries.
      issues.append(RetainedCoverageIssue(key, "UNSUPPORTED_RETAINED_INPUT"))
      continue
    if provision == "RETAINED_HISTORY":
      if not node.is_history or actions.get(key) not in {None, "PRESERVE_HISTORY"}:
        raise RetainedCoverageError("Retained history cannot be reset or replaced by this proposal.")
    elif node.is_history or key in actions:
      raise RetainedCoverageError("Retained snapshot cannot also be a planned load action.")

    applied = recorded.get(key)
    if applied is None or not applied.active:
      issues.append(RetainedCoverageIssue(key, "RETAINED_CONTRACT_NOT_APPLIED"))
      continue
    if applied.fingerprint != desired.fingerprint:
      issues.append(RetainedCoverageIssue(key, "RETAINED_CONTRACT_CHANGED"))
      continue
    columns = desired.column_states
    if (not desired.active or desired.is_hist != node.is_history
        or desired.historize != node.historize or desired.incremental_strategy != node.incremental_strategy
        or not any(column.active for column in columns)
        or len(columns) != len(desired.columns_by_name)
        or any(column.active and (not column.datatype or column.unknown_contract_fields)
               for column in columns)):
      issues.append(RetainedCoverageIssue(key, "RETAINED_CONTRACT_UNVERIFIED"))
      continue

    target = targets_by_key.get(key)
    target_state = target_states_by_key.get(key)
    schema = getattr(target, "target_schema", None)
    schema_name, table_name = getattr(schema, "schema_name", None), getattr(target, "target_dataset_name", None)
    target_id = getattr(target, "pk", None)
    if (target is None or not getattr(target, "active", False)
        or type(target_id) is not int or target_id <= 0
        or not isinstance(schema_name, str) or not schema_name.strip()
        or not isinstance(table_name, str) or not table_name.strip()
        or f"{getattr(schema, 'short_name', None)}.{table_name}" != key
        or getattr(target, "effective_materialization_type", None) != node.materialization_type
        or target_state is None or target_state.fingerprint != desired.fingerprint):
      issues.append(RetainedCoverageIssue(key, "RETAINED_METADATA_CHANGED_OR_UNAVAILABLE"))
      continue

    contracts.append(RetainedInputContract(
      dataset_key=key, provision=provision, target_dataset_id=target_id,
      schema_name=schema_name, table_name=table_name, materialization_type=node.materialization_type,
      dataset_fingerprint=desired.fingerprint,
    ))

  return RetainedCoveragePreparation(
    proposal.fingerprint, tuple(contracts), tuple(issues),
  )


def _prepare_current(*, proposal, graph, current_state):
  from django.db.models import Prefetch
  from metadata.models import TargetColumn, TargetDataset
  from .paths import ArchitectureArtifactContext
  from .service import ArchitectureStateService
  from .store import ArchitectureStateStore

  required = retained_requirements(proposal)
  recorded = None
  targets_by_key = {}
  target_states_by_key = {}
  if required:
    context = ArchitectureArtifactContext(proposal.plan.profile_name, proposal.plan.target_system_short)
    state_store = ArchitectureStateStore(context=context)
    recorded = state_store.load()
    pairs = [key.split(".", 1) for key in sorted(required)]
    targets = tuple(
      target for target in TargetDataset.objects.filter(
        active=True, target_schema__short_name__in=sorted({layer for layer, _ in pairs}),
        target_dataset_name__in=sorted({name for _, name in pairs}),
      ).select_related("target_schema").prefetch_related(Prefetch(
        "target_columns", queryset=TargetColumn.objects.order_by("ordinal_position", "id"),
        to_attr="_architecture_state_columns",
      ))
      if f"{target.target_schema.short_name}.{target.target_dataset_name}" in required
    )
    targets_by_key = {
      f"{target.target_schema.short_name}.{target.target_dataset_name}": target for target in targets
    }
    if len(targets_by_key) != len(targets):
      raise RetainedCoverageError("Ambiguous retained target dataset metadata.")
    service = ArchitectureStateService()
    service.state_store = state_store
    target_states_by_key = {
      key: service.build_dataset_state(target) for key, target in targets_by_key.items()
    }
  preparation = _prepare(
    proposal=proposal, graph=graph, current_state=current_state, recorded_state=recorded,
    targets_by_key=targets_by_key, target_states_by_key=target_states_by_key,
  )
  return preparation, targets_by_key


def prepare_retained_rebuild_coverage(*, proposal, graph, current_state):
  """Use the recorded target-specific baseline; do not discover or read data."""
  preparation, _ = _prepare_current(proposal=proposal, graph=graph, current_state=current_state)
  return preparation


@dataclass(frozen=True)
class VerifiedRetainedCoverage:
  """Catalog evidence valid only within one coordinated execution.

  The engine is intentionally not serialized; this is not an approval token,
  nor an assertion that the source retained all historical business records.
  """

  proposal_fingerprint: str
  preparation_fingerprint: str
  profile_name: str
  target_system_short: str
  target_system_type: str
  batch_run_id: str
  verified_contracts: tuple[RetainedInputContract, ...]
  engine: object = field(repr=False, compare=False)

  def to_dict(self):
    payload = {
      "artifact_type": "retained_rebuild_coverage",
      "artifact_version": 1,
      "proposal_fingerprint": self.proposal_fingerprint,
      "preparation_fingerprint": self.preparation_fingerprint,
      "profile_name": self.profile_name,
      "target_system_short": self.target_system_short,
      "target_system_type": self.target_system_type,
      "batch_run_id": self.batch_run_id,
      "verified_contracts": [item.to_dict() for item in self.verified_contracts],
    }
    return {**payload, "coverage_fingerprint": _fingerprint(payload)}

  def require_for_execution(self, *, proposal, profile, target_system, engine, batch_run_id):
    keys = {item.dataset_key: item.provision for item in self.verified_contracts}
    if (self.proposal_fingerprint != proposal.fingerprint or self.engine is not engine
        or self.profile_name != proposal.plan.profile_name or self.profile_name != getattr(profile, "name", None)
        or self.target_system_short != proposal.plan.target_system_short
        or self.target_system_short != getattr(target_system, "short_name", None)
        or self.target_system_type != getattr(target_system, "type", None)
        or self.batch_run_id != batch_run_id
        or len(keys) != len(self.verified_contracts) or keys != retained_requirements(proposal)):
      raise RetainedCoverageError("Retained input evidence does not belong to this Controlled Rebuild execution.")


def _verify(
  *, proposal, preparation, current_preparation, targets_by_key, profile, target_system,
  engine, batch_run_id, dialect, verify_structure,
):
  if (not isinstance(preparation, RetainedCoveragePreparation) or preparation != current_preparation
      or preparation.proposal_fingerprint != proposal.fingerprint):
    raise RetainedCoverageError("Retained input contracts changed after rebuild planning.")
  if preparation.unresolved_retained_requirements:
    raise RetainedCoverageError(
      "Resolve retained input coverage before execution: " + ", ".join(
        f"{item.dataset_key} ({item.code})" for item in preparation.unresolved_retained_requirements
      )
    )
  if (getattr(profile, "name", None) != proposal.plan.profile_name
      or getattr(target_system, "short_name", None) != proposal.plan.target_system_short
      or not isinstance(getattr(target_system, "type", None), str) or not target_system.type.strip()
      or not isinstance(batch_run_id, str) or not batch_run_id.strip()):
    raise RetainedCoverageError("Retained input validation requires the planned runtime context.")
  contracts = preparation.retained_contracts
  expected = retained_requirements(proposal)
  if (len(contracts) != len(expected)
      or {item.dataset_key: item.provision for item in contracts} != expected):
    raise RetainedCoverageError("Retained input contracts do not match all required inputs.")
  if contracts and engine is None:
    raise RetainedCoverageError("Retained input validation requires the target execution engine.")

  for item in contracts:
    target = targets_by_key.get(item.dataset_key)
    if target is None or (
      target.pk, target.target_schema.schema_name, target.target_dataset_name,
      target.effective_materialization_type,
    ) != (item.target_dataset_id, item.schema_name, item.table_name, item.materialization_type):
      raise RetainedCoverageError(f"Retained physical target changed: {item.dataset_key}.")
    try:
      # Reuse the dialect-owned positive catalog verification used for
      # reconciliation. No DDL, ingestion, data counts or source reads.
      verify_structure(target_dataset=target, dialect=dialect, exec_engine=engine)
    except Exception as exc:
      raise RetainedCoverageError(f"Retained input verification failed for {item.dataset_key}: {exc}") from exc

  return VerifiedRetainedCoverage(
    proposal.fingerprint, preparation.fingerprint, profile.name, target_system.short_name,
    target_system.type, batch_run_id, contracts, engine,
  )


def verify_retained_rebuild_coverage(
  *, proposal, preparation, profile, target_system, engine, batch_run_id,
):
  """Verify all retained boundaries before any Controlled Rebuild mutation.

  The caller coordinates exclusive use of the target throughout execution.
  Rebuild authorization, derived inputs and history compatibility are
  separate obligations. An empty table is a valid current extent; catalog
  evidence does not establish row-level correctness or historical completeness.
  """
  from metadata.rendering.dialects import get_active_dialect
  from .controlled_rebuild_scope import build_controlled_rebuild_graph
  from .physical_state import verify_reconciliation_structure
  from .service import ArchitectureStateService

  from .paths import ArchitectureArtifactContext
  from .store import ArchitectureStateStore
  from functools import partial
  state_store = ArchitectureStateStore(context=ArchitectureArtifactContext(
    profile.name, target_system.short_name))
  service = ArchitectureStateService()
  service.state_store = state_store
  current_state = service.build_current_state()
  graph = build_controlled_rebuild_graph(current_state=current_state)
  current_preparation, targets = _prepare_current(
    proposal=proposal, graph=graph, current_state=current_state,
  )
  return _verify(
    proposal=proposal, preparation=preparation, current_preparation=current_preparation,
    targets_by_key=targets, profile=profile, target_system=target_system,
    engine=engine, batch_run_id=batch_run_id, dialect=get_active_dialect(target_system.type),
    verify_structure=partial(verify_reconciliation_structure, state_store=state_store),
  )
