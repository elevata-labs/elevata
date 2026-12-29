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

from copy import deepcopy
from datetime import datetime, timezone

from metadata.architecture.paths import resolve_architecture_artifact_context, resolve_architecture_state_dir
from metadata.architecture.store import ArchitectureStateStore
from metadata.architecture.consumer_key_serving import publication_pending_path
from metadata.promotion.canonical import canonical_sha256, canonicalize_metadata_value
from metadata.services.consumer_key_allocation_state import (
  STATE_FILENAME, ConsumerKeyAllocationStateStore,
)
from metadata.services.consumer_key_physical import (
  build_consumer_key_physical_preview, build_consumer_key_owner_physical_preview,
)
from metadata.rendering.dialects.consumer_keys.base import NativeConsumerKeyAllocationError


ALLOCATION_PLAN_VERSION = 1
NATIVE_ALLOCATION_DIALECTS = frozenset({"duckdb", "mssql"})


class ConsumerKeyAllocationError(ValueError):
  """Allocation is not approved, cannot be completed, or needs recovery."""


def _fingerprinted(payload):
  return canonicalize_metadata_value({**payload, "fingerprint": canonical_sha256(payload)})


def _mapping_binding(mapping):
  return {
    "mapping_key": mapping["mapping_key"],
    "schema_name": mapping["schema_name"],
    "table_name": mapping["table_name"],
    "hash_contract_fingerprint": mapping["hash_contract_fingerprint"],
  }


def _mapping_record(mapping, evidence):
  return {**_mapping_binding(mapping), "evidence": evidence}


def _plan(*, physical, context_label, target_binding, initialize, state, allocator, owner_refresh=False):
  report = {
    "allocation_plan_version": ALLOCATION_PLAN_VERSION,
    "physical_plan_fingerprint": physical["fingerprint"],
    "target_context": context_label,
    "target_binding": target_binding,
    "dialect": physical["dialect"],
    "initialization_authorized": bool(initialize),
    "status": "ready",
    "issues": [],
    "mappings": [],
    "mapping_count": 0,
    "new_hash_count": 0,
    "warehouse_inspected": True,
    "serving_ready": False,
  }
  if owner_refresh:
    report["execution_mode"] = "owner_refresh"
    report["deferred_initializations"] = []
    report["published_mapping_keys"] = physical.get("published_mapping_keys", [])
  if state["pending"] is not None:
    report["status"] = "blocked"
    report["issues"].append({"code": "allocation_outcome_uncertain",
      "reason": "A previous allocation has an unresolved pending record. Recover and reconcile the original mapping before retrying."})
    return _fingerprinted(report)
  for mapping in physical["mappings"]:
    key = mapping["mapping_key"]
    recorded = state["mappings"].get(key)
    try:
      # An ordinary owner load is not authorization to create a mapping.
      # An unknown existing table must still be rejected by the allocator.
      if owner_refresh and key in physical.get("published_mapping_keys", ()) and recorded is None:
        raise NativeConsumerKeyAllocationError(
          "A published Consumer Key mapping requires existing allocation evidence. Controlled recovery is required.")
      if owner_refresh and recorded is None and not allocator.mapping_exists(mapping):
        report["deferred_initializations"].append({
          "mapping_key": key, "logical_name": mapping["logical_name"],
          "reason": "A reviewed first initialization is required before automatic refresh.",
        })
        continue
      if recorded is not None and _mapping_binding(mapping) != {k: recorded[k] for k in _mapping_binding(mapping)}:
        raise NativeConsumerKeyAllocationError(
          "The registered mapping namespace or hash contract changed. Controlled relocation or hash-contract review is required.")
      operation = allocator.preview_mapping(mapping, recorded=recorded, allow_initialize=initialize)
      report["mappings"].append(operation)
    except NativeConsumerKeyAllocationError as exc:
      report["issues"].append({"mapping_key": key, "logical_name": mapping["logical_name"],
        "code": "mapping_precondition_failed", "reason": str(exc)})
  if report["issues"]:
    report["status"] = "blocked"
  elif all(item["action"] == "unchanged" for item in report["mappings"]):
    report["status"] = (
      "initialization_required" if owner_refresh and report["deferred_initializations"] else "no_changes"
    )
  report["mapping_count"] = len(report["mappings"])
  report["new_hash_count"] = sum(item["new_hash_count"] for item in report["mappings"])
  return _fingerprinted(report)


def allocate_duckdb_consumer_keys(*, dialect, engine, target_system_short,
    initialize=False, execute=False, expected_fingerprint=None, state_path=None, profile_name=None):
  """Controlled first DuckDB allocation path; no Serving/export mutation.

  The first invocation is a read-only warehouse preflight. Executing requires
  a fresh matching fingerprint and explicit first-init authorization where
  needed. Registered but undemanded mappings are not touched.
  """
  return _allocate_native(
    dialect_name="duckdb", dialect=dialect, engine=engine, target_system_short=target_system_short,
    initialize=initialize, execute=execute, expected_fingerprint=expected_fingerprint,
    state_path=state_path, profile_name=profile_name,
    build_physical=lambda: build_consumer_key_physical_preview(dialect=dialect),
  )


def allocate_mssql_consumer_keys(*, dialect, engine, target_system_short,
    initialize=False, execute=False, expected_fingerprint=None, state_path=None, profile_name=None):
  """Reviewed SQL Server allocation; no Serving/export mutation."""
  return _allocate_native(
    dialect_name="mssql", dialect=dialect, engine=engine, target_system_short=target_system_short,
    initialize=initialize, execute=execute, expected_fingerprint=expected_fingerprint,
    state_path=state_path, profile_name=profile_name,
    build_physical=lambda: build_consumer_key_physical_preview(dialect=dialect),
  )



def verify_applied_consumer_keys(*, dialect, engine, target_system_short,
    mapping_keys, profile_name=None, state_path=None):
  """Read-only preflight of the exact namespaces used by an applied view.

  No first initialization or append is permitted here. The native allocator
  requires matching durable evidence for every existing table.
  """
  from metadata.services.consumer_key_physical import build_consumer_key_applied_physical_preview
  keys = frozenset(mapping_keys)
  if not keys:
    raise ConsumerKeyAllocationError("Applied mapping verification requires a nonempty namespace set.")
  return _allocate_native(
    dialect_name=dialect.DIALECT_NAME, dialect=dialect, engine=engine, target_system_short=target_system_short,
    initialize=False, execute=False, expected_fingerprint=None, state_path=state_path,
    profile_name=profile_name,
    build_physical=lambda: build_consumer_key_applied_physical_preview(dialect=dialect, mapping_keys=keys),
  )

def refresh_consumer_keys_for_owner(*, dialect, engine, target_system_short,
    owner_dataset_id, profile_name=None, state_path=None, architecture_state_store=None):
  """Append only to already initialized mappings after a successful owner load.

  A fresh scoped preflight and append are performed in the same locked native
  transaction. No manual fingerprint or first initialization permission is
  implied by normal dataset execution. Applied Serving demand is maintained
  even if the global configuration is disabled. Return None if neither
  current semantic nor applied published demand exists for the owner.
  """
  context = resolve_architecture_artifact_context(
    profile_name=profile_name, target_system_short=target_system_short)
  store = architecture_state_store if architecture_state_store is not None else ArchitectureStateStore(context=context)

  def build_physical():
    if publication_pending_path(store).exists():
      raise ConsumerKeyAllocationError("Consumer Key Serving publication requires recovery before refreshing.")
    return build_consumer_key_owner_physical_preview(
      dialect=dialect, owner_dataset_id=owner_dataset_id, recorded=store.load())

  return _allocate_native(
    dialect_name=dialect.DIALECT_NAME, dialect=dialect, engine=engine, target_system_short=target_system_short,
    initialize=False, execute=True, expected_fingerprint=None, state_path=state_path,
    profile_name=profile_name, owner_refresh=True,
    build_physical=build_physical,
  )


def _allocate_native(*, dialect_name, dialect, engine, target_system_short, initialize, execute,
    expected_fingerprint, state_path, build_physical, profile_name=None, owner_refresh=False):
  if dialect_name not in NATIVE_ALLOCATION_DIALECTS or dialect.DIALECT_NAME != dialect_name:
    raise ConsumerKeyAllocationError("Consumer Key allocation requires the matching supported dialect.")
  if owner_refresh and (initialize or not execute):
    raise ConsumerKeyAllocationError("Owner refresh may only append to initialized mappings.")
  if execute and not owner_refresh and not expected_fingerprint:
    raise ConsumerKeyAllocationError("Execution requires the fingerprint from a reviewed allocation preflight.")
  physical = build_physical()
  if physical is None and owner_refresh:
    return None
  if getattr(engine, "dialect_name", None) != dialect_name:
    raise ConsumerKeyAllocationError("Consumer Key allocation requires the matching native execution engine.")
  if physical["status"] != "preview":
    return _fingerprinted({
      "allocation_plan_version": ALLOCATION_PLAN_VERSION,
      "physical_plan_fingerprint": physical["fingerprint"],
      "dialect": dialect_name, "status": physical["status"], "issues": physical["issues"],
      "mappings": [], "mapping_count": 0, "new_hash_count": 0,
      "warehouse_inspected": False, "serving_ready": False,
    })
  context = resolve_architecture_artifact_context(
    profile_name=profile_name, target_system_short=target_system_short)
  target_binding = engine.consumer_key_target_binding()
  state_path = state_path if state_path is not None else resolve_architecture_state_dir(context=context) / STATE_FILENAME
  store = ConsumerKeyAllocationStateStore(state_path, context_label=context.label, target_binding=target_binding)
  with store.locked():
    state = store.load()
    result_state = None
    result = None
    # The same transaction covers preflight, all mapping DDL, data writes,
    # and post-write validation. State is durable before mutations and is
    # finalized only after successful native commit.
    transaction_kwargs = ({"expected_target_binding": target_binding} if dialect_name == "mssql" else {})
    with engine.consumer_key_allocation_transaction(**transaction_kwargs) as connection:
      allocator = dialect.get_consumer_key_allocator(connection)
      report = _plan(physical=physical, context_label=context.label, target_binding=target_binding,
        initialize=initialize, state=state, allocator=allocator, owner_refresh=owner_refresh)
      if not execute or report["status"] == "blocked":
        return report
      if not owner_refresh and report["fingerprint"] != expected_fingerprint:
        raise ConsumerKeyAllocationError("The allocation plan changed. Generate and review a new preflight before execution.")
      current = build_physical()
      if current is None or current["fingerprint"] != physical["fingerprint"]:
        raise ConsumerKeyAllocationError("The Semantic Layer or physical mapping contract changed during review.")
      if report["status"] in {"no_changes", "initialization_required"}:
        return report
      pending = deepcopy(state)
      pending["pending"] = {
        "allocation_fingerprint": report["fingerprint"],
        "started_at": datetime.now(timezone.utc).isoformat(),
        "mappings": [item["mapping_key"] for item in report["mappings"] if item["action"] != "unchanged"],
      }
      store.save(pending)
      result_state = deepcopy(state)
      physical_by_key = {item["mapping_key"]: item for item in physical["mappings"]}
      changes = []
      for operation in report["mappings"]:
        mapping = physical_by_key[operation["mapping_key"]]
        after = allocator.apply_mapping(mapping, operation, schema_creation_ddl=physical["schema_creation_ddl"])
        result_state["mappings"][mapping["mapping_key"]] = _mapping_record(mapping, after)
        changes.append({**operation, "after": after})
      # Re-prove metadata immediately before committing. This does not
      # claim to serialize independent metadata editors.
      current = build_physical()
      if current is None or current["fingerprint"] != physical["fingerprint"]:
        raise ConsumerKeyAllocationError("The mapping contract changed during allocation. The warehouse transaction was not approved to commit.")
      result = _fingerprinted({
        "allocation_plan_version": ALLOCATION_PLAN_VERSION,
        "reviewed_allocation_fingerprint": report["fingerprint"],
        "physical_plan_fingerprint": physical["fingerprint"],
        "target_context": context.label, "target_binding": target_binding, "dialect": dialect_name,
        "status": "applied", "mappings": changes,
        **({"execution_mode": "owner_refresh",
            "deferred_initializations": report["deferred_initializations"],
            "published_mapping_keys": report["published_mapping_keys"]} if owner_refresh else {}),
        "mapping_count": len(changes),
        "allocated_count": sum(item["new_hash_count"] for item in changes),
        "issues": [], "warehouse_inspected": True, "serving_ready": False,
      })
    # The native transaction committed successfully on context exit. If this
    # final write reports an error, do not retry blindly: the pending marker
    # may remain and the durable evidence must be verified before proceeding.
    result_state["pending"] = None
    store.save(result_state)
    return result
