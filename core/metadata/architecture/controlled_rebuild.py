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
import hashlib
import json
import re
from typing import Literal


CONTROLLED_REBUILD_PLAN_VERSION = 3

RebuildIntent = Literal["ON_DEMAND_INITIAL_LOAD", "IDENTITY_REBUILD"]
RebuildActionKind = Literal[
  "FULL_EXTRACT", "FULL_REBUILD", "RECREATE_VIEW", "RESET_HISTORY", "UPDATE_CONTRACT",
  "CONFIGURED_LOAD", "PRESERVE_HISTORY",
]

_ACTION_KINDS = frozenset({
  "FULL_EXTRACT", "FULL_REBUILD", "RECREATE_VIEW", "RESET_HISTORY", "UPDATE_CONTRACT",
  "CONFIGURED_LOAD", "PRESERVE_HISTORY",
})
_FINGERPRINT = re.compile(r"[0-9a-f]{64}\Z")


def _text(value: str, label: str) -> str:
  if not isinstance(value, str) or not value or value != value.strip():
    raise ValueError(f"Controlled Rebuild requires a valid {label}.")
  return value


def _key(value: str) -> str:
  value = _text(value, "dataset key")
  schema, sep, dataset = value.partition(".")
  if not sep or not schema.strip() or not dataset.strip():
    raise ValueError(f"Invalid Controlled Rebuild dataset key: {value}")
  return value


def _keys(values: tuple[str, ...], label: str) -> tuple[str, ...]:
  if isinstance(values, str):
    raise ValueError(f"Controlled Rebuild {label} must be a collection of keys.")
  keys = tuple(_key(value) for value in values)
  if len(set(keys)) != len(keys):
    raise ValueError(f"Duplicate Controlled Rebuild {label}.")
  return tuple(sorted(keys))


@dataclass(frozen=True)
class ControlledRebuildAction:
  """One proposed dataset-level action, not an executable instruction."""

  dataset_key: str
  kind: RebuildActionKind

  def __post_init__(self) -> None:
    _key(self.dataset_key)
    if self.kind not in _ACTION_KINDS:
      raise ValueError(f"Unsupported Controlled Rebuild action: {self.kind}")
    if self.kind == "FULL_EXTRACT" and not self.dataset_key.startswith("raw."):
      raise ValueError("FULL_EXTRACT requires a RAW dataset.")

  def to_dict(self) -> dict[str, str]:
    return {"dataset_key": self.dataset_key, "kind": self.kind}


@dataclass(frozen=True)
class RebuildExecutionScopeBinding:
  """Exact existing Architecture Control resolution, never a scope resolver."""

  dependency_mode: str
  root_dataset_keys: tuple[str, ...]
  execution_dataset_keys: tuple[str, ...]

  @classmethod
  def from_resolution(cls, resolution):
    if resolution is None:
      raise ValueError("Controlled Rebuild requires the existing execution scope resolution.")
    try:
      return cls(
        dependency_mode=resolution.dependency_mode,
        root_dataset_keys=resolution.root_dataset_keys,
        execution_dataset_keys=resolution.execution_dataset_keys,
      )
    except AttributeError as exc:
      raise ValueError("Invalid Controlled Rebuild execution scope resolution.") from exc

  def __post_init__(self):
    if self.dependency_mode not in {"with_dependencies", "target_only"}:
      raise ValueError("Invalid Controlled Rebuild execution dependency mode.")
    roots = _keys(self.root_dataset_keys, "execution roots")
    if isinstance(self.execution_dataset_keys, (str, bytes)):
      raise ValueError("Controlled Rebuild execution order must be a collection of keys.")
    order = tuple(_key(key) for key in self.execution_dataset_keys)
    if not roots or len(order) != len(set(order)) or not set(roots) <= set(order):
      raise ValueError("Invalid Controlled Rebuild execution scope resolution.")
    if self.dependency_mode == "target_only" and (len(roots) != 1 or order != roots):
      raise ValueError("Target-only execution must contain exactly its selected target.")
    object.__setattr__(self, "root_dataset_keys", roots)
    # Keep execution order exactly as resolved, not sorted like intent sets.
    object.__setattr__(self, "execution_dataset_keys", order)

  def to_dict(self):
    return {
      "dependency_mode": self.dependency_mode,
      "root_dataset_keys": list(self.root_dataset_keys),
      "execution_dataset_keys": list(self.execution_dataset_keys),
    }


@dataclass(frozen=True)
class ControlledRebuildPlan:
  """Immutable proposal shared by operational and architecture-driven rebuilds.

  Intent scope and actions are canonical sets. The optional execution scope
  binding records the existing runtime order and dependency mode; it is
  required for operational execution. The caller must
  resolve complete dependencies, prove source coverage, validate all policies,
  bind authorization, and derive safe execution ordering before execution.
  This contract deliberately cannot authorize a load or modify an applied state.
  """

  intent: RebuildIntent
  profile_name: str
  target_system_short: str
  scope_key: str
  architecture_fingerprint: str
  baseline_fingerprint: str
  report_fingerprint: str
  dependency_graph_fingerprint: str
  root_dataset_keys: tuple[str, ...]
  scope_dataset_keys: tuple[str, ...]
  actions: tuple[ControlledRebuildAction, ...]
  full_coverage_required_dataset_keys: tuple[str, ...]
  execution_scope_binding: RebuildExecutionScopeBinding | None = None

  def __post_init__(self) -> None:
    if self.intent not in {"ON_DEMAND_INITIAL_LOAD", "IDENTITY_REBUILD"}:
      raise ValueError(f"Unsupported Controlled Rebuild intent: {self.intent}")
    for name in ("profile_name", "target_system_short", "scope_key"):
      _text(getattr(self, name), name)
    for name in (
      "architecture_fingerprint", "baseline_fingerprint", "report_fingerprint",
      "dependency_graph_fingerprint",
    ):
      value = getattr(self, name)
      if not isinstance(value, str) or not _FINGERPRINT.fullmatch(value):
        raise ValueError(f"Invalid Controlled Rebuild {name}.")

    roots = _keys(self.root_dataset_keys, "roots")
    scope = _keys(self.scope_dataset_keys, "scope keys")
    coverage = _keys(self.full_coverage_required_dataset_keys, "coverage keys")
    scope_set = set(scope)
    if not roots or not set(roots) <= scope_set:
      raise ValueError("Controlled Rebuild roots must be nonempty and inside the scope.")
    if not set(coverage) <= scope_set:
      raise ValueError("Controlled Rebuild coverage requirements must be inside the scope.")
    actions = tuple(self.actions)
    if not actions or any(not isinstance(action, ControlledRebuildAction) for action in actions):
      raise ValueError("Controlled Rebuild requires explicit dataset actions.")
    if len({action.dataset_key for action in actions}) != len(actions):
      raise ValueError("Controlled Rebuild contains multiple actions for one dataset.")
    if any(action.dataset_key not in scope_set for action in actions):
      raise ValueError("Controlled Rebuild actions must be inside the scope.")
    binding = self.execution_scope_binding
    if binding is not None:
      if not isinstance(binding, RebuildExecutionScopeBinding):
        raise ValueError("Invalid Controlled Rebuild execution scope binding.")
      execution_keys = set(binding.execution_dataset_keys)
      if (not execution_keys <= scope_set or not set(roots) <= execution_keys
          or {action.dataset_key for action in actions} != execution_keys):
        raise ValueError("Controlled Rebuild actions must match the resolved execution scope exactly.")
    if not any(action.kind in {"FULL_EXTRACT", "FULL_REBUILD", "RESET_HISTORY"} for action in actions):
      raise ValueError("Controlled Rebuild requires a data rebuild or reset action.")
    if not {action.dataset_key for action in actions if action.kind == "FULL_EXTRACT"} <= set(coverage):
      raise ValueError("Every full extraction requires full source coverage evidence.")

    object.__setattr__(self, "root_dataset_keys", roots)
    object.__setattr__(self, "scope_dataset_keys", scope)
    object.__setattr__(self, "full_coverage_required_dataset_keys", coverage)
    object.__setattr__(self, "actions", tuple(sorted(actions, key=lambda action: action.dataset_key)))

  @property
  def history_reset_dataset_keys(self) -> tuple[str, ...]:
    return tuple(action.dataset_key for action in self.actions if action.kind == "RESET_HISTORY")

  @property
  def requires_history_reset_approval(self) -> bool:
    """At minimum, explicit history loss always requires separate approval.

    Other rebuild actions may also be destructive; their authorization is the
    responsibility of the policy integration, not inferred from this property.
    """
    return bool(self.history_reset_dataset_keys)

  def fingerprint_payload(self) -> dict:
    return {
      "artifact_type": "controlled_rebuild_plan",
      "artifact_version": CONTROLLED_REBUILD_PLAN_VERSION,
      "intent": self.intent,
      "profile_name": self.profile_name,
      "target_system_short": self.target_system_short,
      "scope_key": self.scope_key,
      "architecture_fingerprint": self.architecture_fingerprint,
      "baseline_fingerprint": self.baseline_fingerprint,
      "report_fingerprint": self.report_fingerprint,
      "dependency_graph_fingerprint": self.dependency_graph_fingerprint,
      "root_dataset_keys": list(self.root_dataset_keys),
      "scope_dataset_keys": list(self.scope_dataset_keys),
      "actions": [action.to_dict() for action in self.actions],
      "full_coverage_required_dataset_keys": list(self.full_coverage_required_dataset_keys),
      "execution_scope_binding": (
        self.execution_scope_binding.to_dict() if self.execution_scope_binding is not None else None
      ),
    }

  @property
  def fingerprint(self) -> str:
    payload = json.dumps(self.fingerprint_payload(), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()

  def to_dict(self) -> dict:
    return {**self.fingerprint_payload(), "plan_fingerprint": self.fingerprint}
