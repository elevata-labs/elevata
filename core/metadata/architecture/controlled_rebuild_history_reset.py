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

from .controlled_rebuild_planning import ControlledRebuildProposal
from .state import ArchitectureState


class ControlledRebuildHistoryResetError(ValueError):
  """The exact history and complete base contract cannot be established."""


def _fingerprint(payload):
  canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
  return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class HistoryResetTarget:
  dataset_key: str
  target_dataset_id: int
  schema_name: str
  table_name: str
  dataset_fingerprint: str


@dataclass(frozen=True)
class HistoryResetContract:
  history: HistoryResetTarget
  base: HistoryResetTarget

  @property
  def fingerprint(self):
    return _fingerprint(asdict(self))

  def to_dict(self):
    return {**asdict(self), "contract_fingerprint": self.fingerprint}


@dataclass(frozen=True)
class HistoryResetPreparation:
  """Metadata-only preparation of the exact explicit history reset actions."""

  proposal_fingerprint: str
  reset_contracts: tuple[HistoryResetContract, ...]

  def to_dict(self):
    payload = {
      "artifact_type": "controlled_rebuild_history_reset_preparation",
      "artifact_version": 2,
      "reset_method": "DROP_CREATE",
      "proposal_fingerprint": self.proposal_fingerprint,
      "reset_contracts": [contract.to_dict() for contract in self.reset_contracts],
    }
    return {**payload, "preparation_fingerprint": _fingerprint(payload)}


def _target_binding(target, *, key, state):
  schema = getattr(target, "target_schema", None)
  schema_name = getattr(schema, "schema_name", None)
  table_name = getattr(target, "target_dataset_name", None)
  if (not getattr(target, "active", False) or not isinstance(schema_name, str) or not schema_name.strip()
      or key != f"{getattr(schema, 'short_name', None)}.{table_name}"
      or type(getattr(target, "pk", None)) is not int or target.pk <= 0
      or getattr(target, "effective_materialization_type", None) not in {"table", "incremental"}
      or state.dataset_key != key or not state.active):
    raise ControlledRebuildHistoryResetError(f"History reset target metadata is unavailable or changed: {key}.")
  return HistoryResetTarget(key, target.pk, schema_name, table_name, state.fingerprint)


def require_reset_target(contract, *, target, state):
  """Use freshly reloaded dataset metadata immediately before the mutation."""
  binding = _target_binding(target, key=contract.dataset_key, state=state)
  if binding != contract:
    raise ControlledRebuildHistoryResetError(f"History reset physical binding changed: {contract.dataset_key}.")


def _prepare(*, proposal, graph, current_state, targets_by_key, target_states_by_key):
  if not isinstance(proposal, ControlledRebuildProposal) or not isinstance(current_state, ArchitectureState):
    raise ControlledRebuildHistoryResetError("Expected the current Controlled Rebuild proposal and architecture state.")
  p = proposal.plan
  current = current_state.datasets_by_key
  if (p.dependency_graph_fingerprint != graph.fingerprint
      or p.architecture_fingerprint != current_state.fingerprint
      or set(current) != set(graph.by_key) or len(current) != len(current_state.datasets)):
    raise ControlledRebuildHistoryResetError("History reset graph or architecture state changed.")
  if not p.history_reset_dataset_keys:
    return HistoryResetPreparation(proposal.fingerprint, ())
  binding = p.execution_scope_binding
  if binding is None:
    raise ControlledRebuildHistoryResetError("History reset requires the resolved operational execution scope.")
  action_by_key = {action.dataset_key: action.kind for action in p.actions}
  provisions = {item.dataset_key: item.provision for item in proposal.coverage_requirements}
  history_bases = {history: base for base, history in graph.history_by_base.items()}
  position = {key: i for i, key in enumerate(binding.execution_dataset_keys)}
  contracts = []
  physical_targets = set()
  for history_key in p.history_reset_dataset_keys:
    base_key = history_bases.get(history_key)
    if (base_key not in position or history_key not in position or position[base_key] >= position[history_key]
        or provisions.get(base_key) != "DERIVED"):
      raise ControlledRebuildHistoryResetError(
        f"History reset requires the complete base to be processed first: {history_key}."
      )
    base_node = graph.by_key[base_key]
    if not (action_by_key.get(base_key) == "FULL_REBUILD"
            or (action_by_key.get(base_key) == "CONFIGURED_LOAD" and base_node.incremental_strategy == "full")):
      raise ControlledRebuildHistoryResetError(f"History reset cannot start from a configured delta: {history_key}.")
    bindings = []
    for key in (history_key, base_key):
      desired = current[key]
      observed = target_states_by_key.get(key)
      target = targets_by_key.get(key)
      if (observed is None or observed.fingerprint != desired.fingerprint
          or getattr(target, "is_hist", None) != desired.is_hist
          or getattr(target, "historize", None) != desired.historize
          or getattr(target, "incremental_strategy", None) != desired.incremental_strategy):
        raise ControlledRebuildHistoryResetError(f"History reset dataset contract changed: {key}.")
      bindings.append(_target_binding(target, key=key, state=desired))
    history, base = bindings
    if (history.target_dataset_id == base.target_dataset_id
        or (history.schema_name, history.table_name) == (base.schema_name, base.table_name)
        or history.schema_name != base.schema_name or history.table_name != base.table_name + "_hist"
        or not current[history_key].is_hist or not current[base_key].historize
        or current[history_key].incremental_strategy != "historize"):
      raise ControlledRebuildHistoryResetError(f"Invalid canonical history/base binding: {history_key}.")
    physical = (history.schema_name, history.table_name)
    if physical in physical_targets:
      raise ControlledRebuildHistoryResetError("History reset has duplicate physical targets.")
    physical_targets.add(physical)
    contracts.append(HistoryResetContract(history, base))
  return HistoryResetPreparation(proposal.fingerprint, tuple(contracts))


def prepare_history_resets(*, proposal, graph, current_state):
  """Resolve only selected reset targets; do not read warehouse rows."""
  keys = set(proposal.plan.history_reset_dataset_keys)
  if not keys:
    return _prepare(proposal=proposal, graph=graph, current_state=current_state,
                    targets_by_key={}, target_states_by_key={})
  from metadata.models import TargetDataset
  from .service import ArchitectureStateService

  keys.update(base for base, history in graph.history_by_base.items() if history in keys)
  targets = tuple(TargetDataset.objects.filter(
    active=True, target_schema__short_name="rawcore",
    target_dataset_name__in=sorted(key.split(".", 1)[1] for key in keys),
  ).select_related("target_schema"))
  by_key = {f"{td.target_schema.short_name}.{td.target_dataset_name}": td for td in targets}
  if len(by_key) != len(targets):
    raise ControlledRebuildHistoryResetError("History reset target metadata is ambiguous.")
  service = ArchitectureStateService()
  return _prepare(
    proposal=proposal, graph=graph, current_state=current_state, targets_by_key=by_key,
    target_states_by_key={key: service.build_dataset_state(td) for key, td in by_key.items()},
  )
