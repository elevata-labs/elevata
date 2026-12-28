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

from datetime import datetime, timezone
import json
import os
import uuid

from .state import ArchitectureState, _stable_json_hash
from .store import ArchitectureStateStore, ArchitectureStateConflict
from .physical_state import (
  _dispose_if_possible, _target_dataset_for_state, verify_reconciliation_structure,
)
from .service import ArchitectureStateService


def reconciliation_scope(*, current, previous, dataset_keys, all_recorded=False):
  """Resolve an explicit scope; never infer or remove a retired contract."""
  if previous is None and all_recorded:
    raise ValueError("No recorded Architecture State. Select all existing managed datasets explicitly.")
  if all_recorded and dataset_keys:
    raise ValueError("Choose explicit datasets or all recorded datasets, not both.")
  keys = set(previous.datasets_by_key) if all_recorded else set(dataset_keys)
  if not keys:
    raise ValueError("Select at least one dataset for reconciliation.")
  missing = keys - set(current.datasets_by_key)
  if missing:
    raise ValueError("No active declared contract for: " + ", ".join(sorted(missing)))
  # A rename would otherwise leave the former applied contract behind. Normal
  # controlled retirement/rename remains the supported path for that case.
  for key in keys:
    if previous is None:
      continue
    ds = current.datasets_by_key[key]
    for former in ds.former_names:
      old_key = former if "." in former else f"{ds.schema_short_name}.{former}"
      if old_key != key and old_key in previous.datasets_by_key and old_key not in current.datasets_by_key:
        raise ValueError(f"Pending dataset rename {old_key} -> {key}; reconcile the rename through Architecture Control first.")
  return tuple(sorted(keys))


def reconciled_state(*, previous, current, scope):
  """Replace only explicitly attested dataset contracts, not semantic rows."""
  merged = dict(previous.datasets_by_key) if previous is not None else {}
  merged.update({key: current.datasets_by_key[key] for key in scope})
  return ArchitectureState(
    datasets=tuple(merged[key] for key in sorted(merged)),
    semantic_contract=previous.semantic_contract if previous is not None else (),
  )


def reconciliation_payload(*, context, previous, current, scope, verified_metadata_fingerprint):
  """Bind confirmation to the runtime, exact state snapshots and scope."""
  result = reconciled_state(previous=previous, current=current, scope=scope)
  payload = {
    "artifact_type": "architecture_reconciliation_review",
    "artifact_version": 1,
    "profile_name": context.profile_name,
    "target_system_short": context.target_system_short,
    "dataset_keys": list(scope),
    "verified_metadata_fingerprint": verified_metadata_fingerprint,
    "recorded_state_fingerprint": (_stable_json_hash(ArchitectureStateStore.serialize(previous))
                                   if previous is not None else None),
    "declared_state_fingerprint": _stable_json_hash(ArchitectureStateStore.serialize(current)),
    "result_state_fingerprint": _stable_json_hash(ArchitectureStateStore.serialize(result)),
    "changed_dataset_keys": [key for key in scope if previous is None or previous.datasets_by_key.get(key) != current.datasets_by_key[key]],
    "dataset_contracts": [
      {"dataset_key": key,
       "before": previous.datasets_by_key[key].fingerprint_payload() if previous is not None and key in previous.datasets_by_key else None,
       "after": current.datasets_by_key[key].fingerprint_payload()}
      for key in scope
    ],
  }
  return {**payload, "reconciliation_fingerprint": _stable_json_hash(payload)}


def verify_reconciliation_scope(*, current, scope, dialect, target_system, missing_baseline=False, state_store=None):
  """Read target catalog evidence using one engine; perform no target writes."""
  engine = dialect.get_execution_engine(target_system)
  evidence = {}
  try:
    service = ArchitectureStateService()
    service.state_store = state_store
    if missing_baseline:
      # Establishing the first recorded baseline must not leave already
      # materialized managed relations unrecorded as if they were new.
      for key in sorted(set(current.datasets_by_key) - set(scope)):
        td = _target_dataset_for_state(current.datasets_by_key[key])
        if td is None:
          raise ValueError(f"Managed dataset unavailable: {key}.")
        info = dialect.introspect_external_landing(
          schema_name=td.target_schema.schema_name,
          table_name=td.target_dataset_name, exec_engine=engine,
        )
        if not isinstance(info, dict) or info.get("table_exists") is not False:
          raise ValueError(f"Missing baseline: existing or unverified relation {key} is outside the reconciliation scope.")
    for key in scope:
      expected = current.datasets_by_key[key]
      td = _target_dataset_for_state(expected)
      if td is None or service.build_dataset_state(td) != expected:
        raise ValueError(f"Declared contract changed for {key}; create a fresh reconciliation review.")
      verify_reconciliation_structure(target_dataset=td, dialect=dialect, exec_engine=engine,
        **({"state_store": state_store} if state_store is not None else {}))
      evidence[key] = {
        "materialization": td.effective_materialization_type,
        "schema_name": td.target_schema.schema_name,
        "columns": [
          {"name": col.target_column_name, "max_length": col.max_length,
           "precision": col.decimal_precision, "scale": col.decimal_scale,
           "surrogate_expression": col.surrogate_expression}
          for col in dialect.get_effective_target_columns(td)
        ],
      }
  finally:
    _dispose_if_possible(engine)
  return _stable_json_hash(evidence)


def commit_reconciliation(*, store, previous, current, scope, review, reason):
  """Atomically advance only attested contracts against the reviewed baseline.

  A durable operator-attestation record precedes the state write. It describes
  the authorized transition, not proof that the transition completed.
  """
  if not reason.strip():
    raise ValueError("An operator reason is required for reconciliation.")
  result = reconciled_state(previous=previous, current=current, scope=scope)
  receipt = None

  def apply(recorded):
    nonlocal receipt
    if recorded != previous:
      raise ArchitectureStateConflict("Recorded Architecture State changed. Create a fresh reconciliation review.")
    service = ArchitectureStateService()
    service.state_store = store
    if service.build_current_state() != current:
      raise ArchitectureStateConflict("Declared Architecture State changed. Create a fresh reconciliation review.")
    if result == recorded:
      return None
    folder = store.state_file_path().parent / "reconciliations"
    folder.mkdir(parents=True, exist_ok=True)
    receipt = folder / f"{uuid.uuid4().hex}.json"
    evidence = {
      **review,
      "artifact_type": "architecture_reconciliation_attestation",
      "recorded_at": datetime.now(timezone.utc).isoformat(),
      "operator_reason": reason.strip(),
      "physical_evidence": "visible declared relation structure checked; view nullability and inferred string widths not verified",
      "operator_attests": "Data, identity, history, dependencies, view semantics and other non-catalog properties already conform to the declared contract.",
      "note": "Authorizes the reviewed state transition; does not certify that the subsequent state write completed.",
    }
    with receipt.open("x", encoding="utf-8") as handle:
      json.dump(evidence, handle, indent=2, ensure_ascii=False)
      handle.flush()
      os.fsync(handle.fileno())
    return result

  store.update(apply)
  return receipt
