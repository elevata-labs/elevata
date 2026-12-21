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

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace

from .diff import diff_architecture_states
from .report_builder import scoped_semantic_contract
from .state import ArchitectureState
from .store import ArchitectureStateConflict, ArchitectureStateStore


def is_external_ingestion_handoff(result: Mapping) -> bool:
  return (
    str(result.get("dataset") or "").startswith("raw.")
    and result.get("status") == "skipped"
    and result.get("kind") == "ingestion"
    and result.get("status_reason") == "external_ingest"
  )


def external_contract_needs_verification(*, dataset_key, recorded_state, current_state) -> bool:
  """Verify additions/changes; never adopt a comparison-only discovered state."""
  current = current_state.datasets_by_key.get(dataset_key) if current_state is not None else None
  if current is None:
    return False
  recorded = recorded_state.datasets_by_key.get(dataset_key) if recorded_state is not None else None
  return recorded is None or recorded.fingerprint != current.fingerprint


def applied_dataset_keys(results: Iterable[Mapping]) -> set[str]:
  """Return successful execution, verified REUSE and verified RAW handoffs.

  The caller must pass actual execute-mode results from the guarded executor,
  never dry-run results or the requested execution scope alone.
  """
  return {
    str(row["dataset"])
    for row in results
    if row.get("dataset") and (
      row.get("status") == "success"
      or (row.get("status") == "skipped" and row.get("kind") == "impact_reuse"
          and row.get("status_reason") == "execution_impact_reuse")
      or (is_external_ingestion_handoff(row) and row.get("external_contract_verified") is True)
    )
  }


@dataclass(frozen=True)
class AppliedRetirementSelection:
  """Metadata-only retirements bound to an approved review snapshot."""

  dataset_keys: tuple[str, ...]
  previous_fingerprint: str
  previous_semantic_fingerprint: str
  current_fingerprint: str
  current_semantic_fingerprint: str

  def validate(self, *, previous_state, current_state) -> None:
    if previous_state is None or (
      previous_state.fingerprint, previous_state.semantic_fingerprint,
      current_state.fingerprint, current_state.semantic_fingerprint,
    ) != (
      self.previous_fingerprint, self.previous_semantic_fingerprint,
      self.current_fingerprint, self.current_semantic_fingerprint,
    ):
      raise ValueError("Architecture State changed since retirement approval. Refresh Architecture Control.")
    if not self.dataset_keys or not set(self.dataset_keys) <= _removed_dataset_keys(previous_state, current_state):
      raise ValueError("Approved retirement no longer matches the Architecture State difference.")


def approved_retirement_selection(*, report, previous_state, current_state,
                                  approval_id: str | None) -> AppliedRetirementSelection | None:
  """Extract only policy-authorized metadata retirements from the reviewed report.

  Call after the controlled execution approval/preview gate has passed.
  """
  keys = {action.dataset_key for action in report.migration_actions
          if action.action_type == "RETIRE_DATASET" and action.strategy == "METADATA_ONLY"}
  if not keys:
    return None
  allowed = {decision.dataset_key for decision in report.policy_decisions
             if decision.action_type == "RETIRE_DATASET" and decision.status == "METADATA_ONLY"}
  if not approval_id or not keys <= allowed or previous_state is None or current_state is None:
    raise ValueError("Dataset retirement requires a matching approved metadata-only Architecture Change Report.")
  if (report.previous_fingerprint != previous_state.fingerprint
      or report.current_fingerprint != current_state.fingerprint):
    raise ValueError("Approved retirement report does not match the reviewed Architecture States.")
  selection = AppliedRetirementSelection(
    dataset_keys=tuple(sorted(keys)),
    previous_fingerprint=previous_state.fingerprint,
    previous_semantic_fingerprint=previous_state.semantic_fingerprint,
    current_fingerprint=current_state.fingerprint,
    current_semantic_fingerprint=current_state.semantic_fingerprint,
  )
  selection.validate(previous_state=previous_state, current_state=current_state)
  return selection


def _removed_dataset_keys(previous_state, current_state) -> set[str]:
  return {change.dataset_key for change in
          diff_architecture_states(previous_state, current_state).dataset_changes
          if change.change_type == "DATASET_REMOVED"}


def merge_applied_architecture_state(
  *,
  previous_state: ArchitectureState | None,
  current_state: ArchitectureState,
  dataset_keys: Iterable[str],
  complete_scope: bool = False,
  retired_dataset_keys: Iterable[str] = (),
) -> ArchitectureState:
  """Advance only the architecture covered by a successful execution.

  Metadata-only retirements require explicit approved scope evidence; they
  do not require a physical dataset outcome. Unapplied changes and unrelated
  retirements remain pending against the recorded state.
  """
  keys = set(dataset_keys)
  current_by_key = current_state.datasets_by_key
  if keys - set(current_by_key):
    raise ValueError("Applied dataset scope is not part of the current Architecture State.")
  retired = set(retired_dataset_keys)
  removed = _removed_dataset_keys(previous_state, current_state)
  if retired - removed:
    raise ValueError("Applied retirement scope is not a removed dataset contract.")
  if complete_scope and keys == set(current_by_key) and retired == removed:
    return current_state
  # No recorded state means no previously applied contracts. Physical discovery
  # is comparison evidence, not a substitute for successfully applied outcomes.
  # The caller validates first-deployment eligibility before executing.
  if previous_state is None:
    previous_state = ArchitectureState()
  previous_by_key = previous_state.datasets_by_key
  datasets = {key: ds for key, ds in previous_by_key.items() if key not in retired}
  former_keys = set()
  for change in diff_architecture_states(previous_state, current_state).dataset_changes:
    if change.change_type != "DATASET_RENAMED" or change.dataset_key not in keys:
      continue
    old_key = change.previous_dataset_name
    if old_key in previous_by_key and old_key not in current_by_key:
      former_keys.add(old_key)
      datasets.pop(old_key, None)
  datasets.update({key: current_by_key[key] for key in keys})

  # Semantic review already has a canonical scoped projection. Calendar range
  # and retention are runtime contracts, so a Calendar's own dataset must be
  # covered; a referencing Serving view alone cannot advance that contract.
  scope = keys | former_keys | retired
  previous_rows = _semantic_rows_for_applied_scope(previous_state, scope)
  current_rows = _semantic_rows_for_applied_scope(
    current_state, keys, available_dataset_keys=set(datasets),
  )
  merged_rows = {_semantic_row_key(row): row for row in previous_state.semantic_contract}
  current_all = {_semantic_row_key(row): row for row in current_state.semantic_contract}
  for row in previous_rows:
    identity = _semantic_row_key(row)
    if identity not in current_all:
      merged_rows.pop(identity, None)
  merged_rows.update({_semantic_row_key(row): row for row in current_rows})
  return ArchitectureState(
    datasets=tuple(datasets[ds.dataset_key] for ds in current_state.datasets if ds.dataset_key in datasets)
      + tuple(datasets[ds.dataset_key] for ds in previous_state.datasets
              if ds.dataset_key not in current_by_key and ds.dataset_key in datasets),
    semantic_contract=tuple(merged_rows[key] for key in sorted(merged_rows)),
  )


def _semantic_rows_for_applied_scope(
  state: ArchitectureState, keys: set[str], *, available_dataset_keys: set[str] | None = None,
) -> tuple[dict, ...]:
  rows = tuple(
    row for row in scoped_semantic_contract(state, tuple(sorted(keys)), keys)
    if row.get("kind") != "calendar" or row.get("dataset") in keys
  )
  if available_dataset_keys is None:
    return rows

  # A scoped semantic report can include dependencies outside the actual load
  # (for example a Fact model's dimensions). Do not establish a semantic
  # contract against a dataset that has never been applied.
  calendars = {row["key"]: row for row in state.semantic_contract if row["kind"] == "calendar"}
  dimensions = {row["key"]: row for row in state.semantic_contract if row["kind"] == "dimension"}

  def dimension_available(row):
    calendar_keys = set(row.get("calendar_candidates", ()))
    if row.get("calendar"):
      calendar_keys.add(row["calendar"])
    return row["dataset"] in available_dataset_keys and all(
      key in calendars and calendars[key]["dataset"] in available_dataset_keys
      for key in calendar_keys
    )

  models = [row for row in rows if row["kind"] == "model"
    and row["fact_dataset"] in available_dataset_keys and all(
      rel["dimension"] in dimensions and dimension_available(dimensions[rel["dimension"]])
      for rel in row["relationships"]
    )]
  model_keys = {row["key"] for row in models}
  domain_keys = {row["domain"] for row in models if row.get("domain")}
  dimension_keys = {rel["dimension"] for row in models for rel in row["relationships"]}
  return tuple(row for row in rows if (
    row["kind"] in {"grain", "calendar"} and row["dataset"] in available_dataset_keys
    or row["kind"] == "model" and row["key"] in model_keys
    or row["kind"] == "domain" and row["key"] in domain_keys
    or row["kind"] == "dimension" and dimension_available(row) and (
      row["dataset"] in keys or row["key"] in dimension_keys
    )
  ))


def _semantic_row_key(row: dict) -> tuple[str, str]:
  return str(row["kind"]), str(row.get("key") or row.get("dataset"))


def persist_applied_architecture_state(
  *, store: ArchitectureStateStore,
  expected_state: ArchitectureState | None,
  current_state: ArchitectureState,
  dataset_keys: Iterable[str],
  relevant_dataset_keys: Iterable[str],
  complete_scope: bool = False,
  initial_scope_verified: bool = False,
  allow_rebase: bool = True,
  approved_retirement: AppliedRetirementSelection | None = None,
  allow_already_applied: bool = False,
  preserve_semantic_contract: bool = False,
) -> tuple[ArchitectureState | None, ArchitectureState | None]:
  """Commit applied outcomes against the baseline used for execution.

  Only unrelated structural changes may be rebased. Full-scope reviews,
  retirement approvals and concurrent semantic changes retain strict snapshot
  binding. The lock protects state persistence, not physical dataset writes.

  A separately authorized physical Identity Rebuild preserves the recorded
  semantic snapshot. Its pending semantic changes require normal review and
  approval rather than being adopted by successful physical dataset outcomes.
  """
  if preserve_semantic_contract and (
      expected_state is None or allow_rebase or approved_retirement is not None
      or allow_already_applied):
    raise ValueError("Preserving the semantic contract requires an exclusive recorded-baseline update.")
  keys = set(dataset_keys)
  retired = set(approved_retirement.dataset_keys) if approved_retirement else set()
  relevant = set(relevant_dataset_keys) | keys | retired
  expected = expected_state if expected_state is not None else ArchitectureState()

  def merge(recorded):
    if allow_already_applied and recorded is not None and recorded != expected_state and (keys or retired):
      # A scheduler may have committed the baseline before its finalization
      # artifact was written. Only accept the exact reviewed result, never
      # overwrite a newer baseline to recreate that result.
      if approved_retirement is not None:
        approved_retirement.validate(previous_state=expected_state, current_state=current_state)
      if (expected_state is not None or initial_scope_verified
          or (complete_scope and keys == set(current_state.datasets_by_key))):
        proposed = merge_applied_architecture_state(
          previous_state=expected_state, current_state=current_state,
          dataset_keys=keys, complete_scope=complete_scope, retired_dataset_keys=retired,
        )
        if recorded == proposed:
          return recorded
    if expected_state is not None and recorded is None:
      raise ArchitectureStateConflict("Recorded Architecture State disappeared during execution. Recover the recorded baseline.")
    if expected_state is None and recorded is not None and not initial_scope_verified:
      raise ArchitectureStateConflict("Recorded Architecture State was established during execution. Refresh Architecture Control.")
    if approved_retirement is not None:
      approved_retirement.validate(previous_state=recorded, current_state=current_state)
    if expected_state is None and not initial_scope_verified and not (
      complete_scope and keys == set(current_state.datasets_by_key)
    ):
      return None
    if not keys and not retired and (not allow_already_applied or expected_state is None):
      return None

    proposed = expected if not keys and not retired else merge_applied_architecture_state(
      previous_state=expected_state, current_state=current_state,
      dataset_keys=keys, complete_scope=complete_scope, retired_dataset_keys=retired,
    )
    if preserve_semantic_contract:
      proposed = replace(proposed, semantic_contract=expected.semantic_contract)
    if recorded == expected_state:
      return proposed

    latest = recorded if recorded is not None else ArchitectureState()
    if (
      not allow_rebase or complete_scope or approved_retirement is not None
      or latest.semantic_fingerprint != expected.semantic_fingerprint
      or proposed.semantic_fingerprint != expected.semantic_fingerprint
    ):
      raise ArchitectureStateConflict("Recorded Architecture State changed during execution. Refresh Architecture Control before reconciliation.")
    before = expected.datasets_by_key
    after = proposed.datasets_by_key
    live = latest.datasets_by_key
    changed = {key for key in before.keys() | after.keys() if before.get(key) != after.get(key)}
    # Include former dataset identities, even if a concurrent run added one
    # after planning. Never silently reinterpret a rename on a newer baseline.
    for key in keys:
      ds = current_state.datasets_by_key[key]
      for name in ds.former_names:
        relevant.add(f"{ds.schema_short_name}.{name}")
        if name.startswith(f"{ds.schema_short_name}."):
          relevant.add(name)
    conflicts = sorted(key for key in relevant | changed if before.get(key) != live.get(key))
    if conflicts:
      raise ArchitectureStateConflict(
        "Recorded Architecture State changed during execution for: " + ", ".join(conflicts)
        + ". Refresh Architecture Control before reconciliation."
      )
    # Apply only the delta derived from the reviewed baseline. Re-running the
    # scoped merge against a newer baseline could adopt extra semantic rows.
    merged = dict(live)
    for key in changed:
      if key in after:
        merged[key] = after[key]
      else:
        merged.pop(key, None)
    order = dict.fromkeys([ds.dataset_key for ds in current_state.datasets]
                          + [ds.dataset_key for ds in latest.datasets]
                          + list(after))
    return ArchitectureState(
      datasets=tuple(merged[key] for key in order if key in merged),
      semantic_contract=proposed.semantic_contract,
    )

  return store.update(merge)
