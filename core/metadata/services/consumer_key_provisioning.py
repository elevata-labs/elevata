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
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4

from django.conf import settings

from metadata.architecture.execution_record import ArchitectureExecutionRecord, ArchitectureExecutionRecordStore
from metadata.architecture.paths import resolve_architecture_artifact_context
from metadata.architecture.service import ArchitectureStateService
from metadata.architecture.consumer_key_serving import publication_pending_path, has_published_consumer_key_fields
from metadata.services.consumer_key_serving_publication import (
  review_consumer_key_serving_publication, publish_consumer_key_serving,
  review_consumer_key_serving_retirement, retire_consumer_key_serving,
)
from metadata.architecture.store import ArchitectureStateStore
from metadata.config.profiles import load_profile
from metadata.config.targets import get_target_system
from metadata.promotion.canonical import canonical_sha256, canonicalize_metadata_value
from metadata.rendering.dialects.dialect_factory import get_active_dialect
from metadata.services.consumer_key_allocation import allocate_duckdb_consumer_keys, ConsumerKeyAllocationError
from metadata.services.consumer_key_allocation_state import ConsumerKeyAllocationStateError
from metadata.services.consumer_key_planning import build_consumer_key_plan, register_consumer_key_mappings


class ConsumerKeyProvisioningError(ValueError):
  """Controlled provisioning cannot proceed with the reviewed evidence."""


def _fingerprinted(payload):
  return canonicalize_metadata_value({**payload, "fingerprint": canonical_sha256(payload)})


def _applied_contracts(plan, *, current, recorded):
  """Require that the loaded owner and proven hash-origin contracts are applied.

  Provisioning must not bind existing warehouse values to a newer unapplied
  identity contract simply because the physical column still has type VARCHAR.
  """
  keys = sorted({f"{ref.layer}.{ref.dataset_name}" for mapping in plan.mappings
    for ref in (mapping.owner, mapping.hash_origin)})
  evidence, issues = [], []
  for key in keys:
    wanted = current.datasets_by_key.get(key)
    applied = recorded.datasets_by_key.get(key) if recorded is not None else None
    if wanted is None or applied is None or wanted.fingerprint != applied.fingerprint:
      issues.append({"code": "owner_contract_not_applied",
        "reason": f"{key}: the current identity contract is not recorded as applied. Complete its ordinary controlled load first."})
    else:
      evidence.append({"dataset": key, "fingerprint": wanted.fingerprint})
  return evidence, issues


@dataclass
class ConsumerKeyProvisioning:
  """Explicit global Semantic Layer review on the current Architecture target.

  No metadata registration or allocation on GET. The two confirmation stages
  keep durable portable UUID assignment separate from actual warehouse review.
  Already registered demand goes directly to physical inspection.
  """
  target: object
  profile: object
  context: object
  dialect: object
  state_store: object
  record_store: object
  authoring: bool
  engine: object | None = None

  @classmethod
  def current(cls):
    target = get_target_system(None)
    profile = load_profile(None)
    context = resolve_architecture_artifact_context(
      profile_name=profile.name, target_system_short=target.short_name)
    return cls(target, profile, context, get_active_dialect(target.type),
      ArchitectureStateStore(context=context), ArchitectureExecutionRecordStore(context=context),
      getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring")

  def close(self):
    if self.engine is not None:
      self.engine.close()
      self.engine = None

  def _engine(self):
    if self.engine is None:
      self.engine = self.dialect.get_execution_engine(self.target)
    return self.engine

  def review(self):
    plan = build_consumer_key_plan()
    semantic = plan.to_payload()
    body = {
      "review_version": 1,
      "target_context": self.context.label,
      "profile": self.profile.name,
      "target_system": self.target.short_name,
      "dialect": self.dialect.DIALECT_NAME,
      "authoring": self.authoring,
      "semantic_plan": semantic,
      "status": plan.status,
      "issues": [],
      "applied_contracts": [],
      "allocation": None,
      "serving_publication": None,
      "serving_retirement": None,
    }
    if publication_pending_path(self.state_store).exists():
      body["status"] = "blocked"
      body["issues"].append({"reason": "A previous Consumer Key Serving publication requires recovery."})
      return _fingerprinted(body)
    if plan.status in {"disabled", "no_demand"}:
      # No active demand is not proof of no previously published fields.
      if self.authoring and self.dialect.DIALECT_NAME == "duckdb" and self.target.active:
        body["serving_retirement"] = self._retirement_review()
      if build_consumer_key_plan().to_payload()["fingerprint"] != semantic["fingerprint"]:
        raise ConsumerKeyProvisioningError("Consumer Key demand changed during review. Reload the current review.")
      return _fingerprinted(body)
    if not self.authoring:
      body["status"] = "unsupported"
      body["issues"].append({"code": "authoring_required",
        "reason": "Controlled Consumer Key provisioning is currently available in the authoring runtime only."})
      return _fingerprinted(body)
    if self.dialect.DIALECT_NAME != "duckdb" or not self.target.active:
      body["status"] = "unsupported"
      body["issues"].append({"code": "target_not_supported",
        "reason": "Controlled provisioning currently requires an active DuckDB target."})
      return _fingerprinted(body)
    if plan.status == "blocked":
      body["issues"].extend({"code": item.code, "reason": f"{item.model_name} / {item.relationship_name}: {item.reason}"}
        for item in plan.relationships if item.state == "blocked")
      return _fingerprinted(body)
    if any(item.mapping_state != "registered" for item in plan.mappings):
      body["status"] = "registration_required"
      return _fingerprinted(body)
    # Inspect warehouses only on the dedicated review page. A current, applied
    # identity contract is mandatory; no implicit rebuild or load is triggered.
    recorded = self.state_store.load()
    current = ArchitectureStateService().build_desired_state()
    contracts, issues = _applied_contracts(plan, current=current, recorded=recorded)
    body["applied_contracts"] = contracts
    if issues:
      body["status"] = "blocked"
      body["issues"] = issues
      return _fingerprinted(body)
    try:
      result = allocate_duckdb_consumer_keys(dialect=self.dialect, engine=self._engine(),
        target_system_short=self.target.short_name, profile_name=self.profile.name, initialize=True)
    except (ConsumerKeyAllocationError, ConsumerKeyAllocationStateError, ValueError) as exc:
      body["status"] = "blocked"
      body["issues"] = [{"code": "warehouse_preflight_failed", "reason": str(exc)}]
      return _fingerprinted(body)
    body["allocation"] = result
    body["status"] = result["status"]
    body["issues"] = result["issues"]
    if result["status"] == "no_changes":
      body["serving_publication"] = review_consumer_key_serving_publication(
        dialect=self.dialect, engine=self._engine(), state_store=self.state_store,
        target_system_short=self.target.short_name, profile_name=self.profile.name)
      if body["serving_publication"]["status"] == "published":
        body["serving_retirement"] = self._retirement_review()
    # A concurrent metadata change must not splice a new physical plan into
    # the review of an earlier demand.
    if build_consumer_key_plan().to_payload()["fingerprint"] != semantic["fingerprint"]:
      raise ConsumerKeyProvisioningError("Consumer Key demand changed during review. Reload the current review.")
    return _fingerprinted(body)

  def _retirement_review(self):
    # Avoid opening a connection solely to discover that no published
    # Consumer Key fields exist on a fresh/disabled target.
    recorded = self.state_store.load()
    if recorded is None and self.state_store.state_file_path().exists():
      return _fingerprinted({"status": "blocked", "views": [], "bindings": [], "retired_field_count": 0,
        "issues": [{"reason": "Recorded Architecture State is unreadable. Recover it before reviewing retirement."}]})
    if not has_published_consumer_key_fields(recorded):
      return None
    reviewed = review_consumer_key_serving_retirement(
      dialect=self.dialect, engine=self._engine(), state_store=self.state_store,
      target_system_short=self.target.short_name, profile_name=self.profile.name)
    return None if reviewed["status"] == "no_retained_fields" else reviewed

  def confirm(self, *, phase, expected_fingerprint, actor):
    """Review again, then execute only the action explicitly confirmed."""
    if phase not in {"register", "allocate", "publish", "retire"} or not expected_fingerprint:
      raise ConsumerKeyProvisioningError("An explicit current Consumer Key review is required.")
    reviewed = self.review()
    if reviewed["fingerprint"] != expected_fingerprint:
      raise ConsumerKeyProvisioningError("Consumer Key review changed. Review the current target and demand again.")
    expected_status = "registration_required" if phase == "register" else "ready"
    action_status = ((reviewed.get("serving_publication") or {}).get("status") if phase == "publish"
      else (reviewed.get("serving_retirement") or {}).get("status") if phase == "retire"
      else reviewed["status"])
    if action_status != expected_status:
      raise ConsumerKeyProvisioningError("The reviewed Consumer Key action is not available.")
    started = datetime.now(timezone.utc).isoformat()
    start = perf_counter()
    success, result, error = False, None, None
    try:
      if phase == "register":
        registered = register_consumer_key_mappings(
          expected_fingerprint=reviewed["semantic_plan"]["fingerprint"])
        result = registered.to_payload()
        success = True
      elif phase == "publish":
        result = publish_consumer_key_serving(
          expected_fingerprint=reviewed["serving_publication"]["fingerprint"],
          dialect=self.dialect, engine=self._engine(), state_store=self.state_store,
          target_system_short=self.target.short_name, profile_name=self.profile.name)
        success = result["status"] == "published"
      elif phase == "retire":
        result = retire_consumer_key_serving(
          expected_fingerprint=reviewed["serving_retirement"]["fingerprint"],
          dialect=self.dialect, engine=self._engine(), state_store=self.state_store,
          target_system_short=self.target.short_name, profile_name=self.profile.name)
        success = result["status"] == "retired"
      else:
        # Recheck applied metadata before executing the fingerprinted native
        # transaction, which independently validates current demand and data.
        plan = build_consumer_key_plan()
        if plan.to_payload()["fingerprint"] != reviewed["semantic_plan"]["fingerprint"]:
          raise ConsumerKeyProvisioningError("Consumer Key demand changed after review.")
        contracts, issues = _applied_contracts(plan,
          current=ArchitectureStateService().build_desired_state(), recorded=self.state_store.load())
        if issues or contracts != reviewed["applied_contracts"]:
          raise ConsumerKeyProvisioningError("Applied identity contracts changed after review.")
        result = allocate_duckdb_consumer_keys(dialect=self.dialect, engine=self._engine(),
          target_system_short=self.target.short_name, profile_name=self.profile.name, initialize=True, execute=True,
          expected_fingerprint=reviewed["allocation"]["fingerprint"])
        success = result["status"] in {"applied", "no_changes"}
        if not success:
          error = "; ".join(issue["reason"] for issue in result["issues"]) or result["status"]
    except Exception as exc:
      error = (f"Serving {phase} stopped ({type(exc).__name__}). Review pending evidence before retrying."
        if phase in {"publish", "retire"} and not isinstance(exc, ValueError) else str(exc))
    if success:
      message = ("Consumer Key mapping identities registered." if phase == "register"
                 else f"Consumer Key Serving publication completed: {len(result['views'])} managed views." if phase == "publish"
                 else f"Consumer Key retirement completed: {result['retired_field_count']} field(s) in {len(result['views'])} managed view(s)." if phase == "retire"
                 else f"Consumer Key provisioning completed: {result.get('allocated_count', 0)} new keys.")
    else:
      message = "Consumer Key provisioning stopped. Review the execution evidence before retrying."
    rows = (f"Target: {self.context.label}", f"Action: {phase}",
            f"Review fingerprint: {reviewed['fingerprint']}", message)
    if result is not None:
      rows += (f"Result fingerprint: {result['fingerprint']}",)
      if phase == "register":
        rows += tuple(f"{item['owner']['dataset_name']}: {item['mapping_key']}"
          for item in result["mappings"])
      elif phase == "publish":
        rows += tuple(f"{item['schema_name']}.{item['dataset_name']}: {item['generated_field_count']} generated Consumer Key field(s)"
          for item in result["views"])
      elif phase == "retire":
        rows += tuple(f"{item['schema_name']}.{item['dataset_name']}: retired {', '.join(item['retired_fields'])}; mapping values preserved"
          for item in result["views"])
      else:
        count_label = "allocated" if success else "candidate_count"
        rows += tuple(f"{item['owner']}: {item['action']}; {count_label}={item['new_hash_count']}"
          for item in result["mappings"])
    errors = (error,) if error else ()
    record = ArchitectureExecutionRecord(
      execution_id=uuid4().hex, started_by=str(actor),
      started_at=started, finished_at=datetime.now(timezone.utc).isoformat(),
      duration_ms=int((perf_counter() - start) * 1000), status="success" if success else "failed",
      message=message, scope_key="semantic_layer.consumer_keys", scope_label="Semantic Layer · Consumer Keys",
      dependency_mode="global_semantic_demand", report_fingerprint=reviewed["semantic_plan"]["fingerprint"],
      approval_id=None, preview_fingerprint=reviewed["fingerprint"],
      command_name=f"consumer_key_{phase}", command_args=(),
      command_options={
        "target_context": self.context.label,
        **({"reviewed_allocation_fingerprint": reviewed["allocation"]["fingerprint"]} if phase == "allocate" else {}),
        **({"result_fingerprint": result["fingerprint"]} if result is not None else {}),
      },
      output_lines=rows, error_lines=errors, output_tail=rows[-20:], error_tail=errors[-20:],
      output_line_count=len(rows), error_line_count=len(errors), output_truncated=False, error_truncated=False,
      execution_outcomes=tuple({
        "dataset": f"bizcore.{item['owner']}", "status": "success", "kind": "consumer_key_allocation",
        "consumer_key_mapping": {
          "mapping_key": item["mapping_key"], "action": item["action"],
          "allocated_count": item["new_hash_count"], "before": item["before"], "after": item.get("after", item["before"]),
        },
      } for item in result["mappings"]) if success and phase == "allocate" else tuple({
        "dataset": f"serving.{item['dataset_name']}", "status": "success",
        "kind": "consumer_key_serving_publication" if phase == "publish" else "consumer_key_serving_retirement",
        **({"retired_fields": item["retired_fields"]} if phase == "retire" else {}),
      } for item in result["views"]) if success and phase in {"publish", "retire"} else (),
    )
    try:
      self.record_store.save(record)
    except Exception as exc:
      raise ConsumerKeyProvisioningError(
        "The execution record could not be saved. Metadata or warehouse changes may already have completed; review the target before retrying."
      ) from exc
    return record
