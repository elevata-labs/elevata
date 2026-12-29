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

from dataclasses import replace
import json
import os

from metadata.architecture.consumer_key_serving import (
  project_consumer_key_serving_state, publication_pending_path,
  read_applied_consumer_key_baseline, ConsumerKeyServingContractError,
)
from metadata.architecture.service import ArchitectureStateService
from metadata.architecture.paths import resolve_architecture_artifact_context, resolve_architecture_state_dir
from metadata.services.consumer_key_allocation import _plan as _allocation_plan
from metadata.services.consumer_key_allocation_state import STATE_FILENAME, ConsumerKeyAllocationStateStore
from metadata.services.consumer_key_physical import (
  build_consumer_key_physical_preview, build_consumer_key_applied_physical_preview,
)
from metadata.rendering.dialects.consumer_keys.base import NativeConsumerKeyServingError
from metadata.services.consumer_key_planning import build_consumer_key_plan, review_applied_identity_contracts
from metadata.services.consumer_key_serving_preview import (
  _fingerprinted, _candidate_shape, _candidate_inspection_transaction, _inspect_rendered_candidate,
  _inspect_candidate_relationships, build_consumer_key_serving_render_preview,
  inspect_duckdb_serving_candidates, inspect_mssql_serving_candidates,
)


class ConsumerKeyServingPublicationError(ValueError):
  """Controlled Serving publication failed or requires recovery."""


def _relation(dialect, schema, name):
  return f"{dialect.quote_ident(schema)}.{dialect.quote_ident(name)}"


def _verify_view(conn, dialect, schema, name, expected):
  if dialect.DIALECT_NAME == "mssql":
    try:
      return dialect.get_consumer_key_serving_inspector(conn).verify_existing_view(
        schema=schema, name=name, expected=expected)
    except NativeConsumerKeyServingError as exc:
      raise ConsumerKeyServingPublicationError(str(exc)) from None
  if conn.execute(
    "SELECT count(*) FROM information_schema.views WHERE table_schema=? AND table_name=?",
    [schema, name],
  ).fetchone()[0] != 1:
    raise ConsumerKeyServingPublicationError(f"{name}: an existing managed view is required.")
  actual = f"SELECT * FROM {_relation(dialect, schema, name)}"
  if _candidate_shape(conn, actual) != _candidate_shape(conn, expected):
    raise ConsumerKeyServingPublicationError(f"{name}: the existing view shape differs from its reviewed contract.")
  # Compare multisets rather than only row count; never adopt a divergent
  # physical view just because its recorded metadata and schema look right.
  for left, right in ((actual, expected), (expected, actual)):
    if conn.execute(f"SELECT 1 FROM (({left}) EXCEPT ALL ({right})) AS difference LIMIT 1").fetchone():
      raise ConsumerKeyServingPublicationError(f"{name}: the existing view differs from the canonical projection.")


def _review(*, dialect, engine, state_store, target_system_short, profile_name=None, state_path=None):
  body = {"status": "blocked", "views": [], "bindings": [], "issues": [], "preflight_fingerprint": None}
  mssql = dialect.DIALECT_NAME == "mssql"
  if mssql:
    body["execution_supported"] = True
  if publication_pending_path(state_store).exists():
    body["issues"].append({"reason": "A previous Serving publication requires recovery. Do not retry or load until its pending evidence is reconciled."})
    return _fingerprinted(body), {}, None
  try:
    if dialect.DIALECT_NAME not in {"duckdb", "mssql"}:
      raise ConsumerKeyServingPublicationError("Serving publication review requires a DuckDB or SQL Server target.")
    recorded = read_applied_consumer_key_baseline(state_store)
    if recorded is None:
      raise ConsumerKeyServingPublicationError("An applied Architecture State is required.")
    service = ArchitectureStateService()
    if mssql:
      plan = build_consumer_key_plan()
      contracts, issues = review_applied_identity_contracts(
        plan, current=service.build_desired_state(), recorded=recorded)
      body["applied_contracts"] = contracts
      if issues:
        body["issues"] = issues
        return _fingerprinted(body), {}, None
    render, candidates = build_consumer_key_serving_render_preview(dialect=dialect, recorded=recorded)
    if mssql and render.get("semantic_plan_fingerprint") != plan.to_payload()["fingerprint"]:
      raise ConsumerKeyServingPublicationError("Semantic demand changed during review.")
    inspect_candidates = inspect_mssql_serving_candidates if mssql else inspect_duckdb_serving_candidates
    inspected = inspect_candidates(preview=render, candidates=candidates,
      dialect=dialect, engine=engine, target_system_short=target_system_short,
      profile_name=profile_name, state_path=state_path, architecture_state_store=state_store)
    body["preflight_fingerprint"] = inspected["fingerprint"]
    body["issues"] = list(inspected["issues"])
    body["bindings"] = [{"dataset_name": item["source_field"]["dataset_name"],
      "column_name": item["source_field"]["column_name"], "proposed_field": item["proposed_field"],
      "owner": item["owner"], "publication_state": item.get("publication_state")} for item in inspected["bindings"]]
    body["views"] = [{key: view.get(key) for key in ("dataset_name", "schema_name",
      "generated_fields", "generated_field_count", "candidate_row_count", "inspection_status",
      "new_field_count", "retained_field_count", "publication_action")}
      for view in inspected["views"]]
    if mssql:
      for view in body["views"]:
        view["existing_view_status"] = "not_checked"
    if inspected["deployment_preflight"] not in {"verified_for_review", "already_projected"} or not candidates:
      if not body["issues"]:
        body["issues"].append({"reason": "Serving publication requires verified candidate and mapping coverage."})
      return _fingerprinted(body), candidates, inspected
    if mssql:
      body["target_context"] = inspected["target_context"]
      body["target_binding"] = inspected["target_binding"]
      if set(candidates) != {view["dataset_name"] for view in body["views"]}:
        raise ConsumerKeyServingPublicationError("The reviewed physical view scope is incomplete.")
    projected = project_consumer_key_serving_state(
      state=service.build_declared_state(), bindings=render["bindings"])
    if (render["demanded_state_fingerprint"] != service.build_desired_state().fingerprint
        or projected.fingerprint != inspected["architecture_preview"]["projected_state_fingerprint"]):
      raise ConsumerKeyServingPublicationError("Desired Serving contract changed during review.")
    already = inspected["deployment_preflight"] == "already_projected"
    changed = [view for view in body["views"] if view["publication_action"] == "extend"]
    architecture = inspected["architecture_preview"]
    if (already != (not changed) or architecture["affected_dataset_count"] != len(changed)
        or len(architecture["column_changes"]) != sum(view["new_field_count"] for view in changed)):
      raise ConsumerKeyServingPublicationError("The reviewed additive delta does not match applied Architecture State.")
    # On SQL Server, bind this separate, read-only view verification to the
    # precise native target and replay the mapping evidence under the lock.
    # DuckDB retains the existing review transaction behavior.
    retained_keys = inspected.get("retained_mapping_keys", [])
    with _candidate_inspection_transaction(dialect=dialect, engine=engine,
        target_system_short=target_system_short, profile_name=profile_name, state_path=state_path,
        allocation={"target_binding": inspected["target_binding"], "fingerprint": inspected["allocation_preflight_fingerprint"]},
        retained={"fingerprint": inspected.get("retained_allocation_preflight_fingerprint")},
        retained_keys=retained_keys) as conn:
      for view in body["views"]:
        name = view["dataset_name"]
        try:
          _verify_view(conn, dialect, render["serving_schema"], name, candidates[name]["previous_select"])
        except Exception:
          if mssql:
            view["existing_view_status"] = "failed"
          raise
        if mssql:
          view["existing_view_status"] = "checked"
    if mssql:
      refreshed = read_applied_consumer_key_baseline(state_store)
      if refreshed is None or refreshed.fingerprint != recorded.fingerprint:
        raise ConsumerKeyServingPublicationError("Applied Architecture State changed during review.")
      fresh, fresh_candidates = build_consumer_key_serving_render_preview(dialect=dialect, recorded=refreshed)
      if fresh != render or fresh_candidates != candidates:
        raise ConsumerKeyServingPublicationError("Serving metadata changed during review.")
    # Do not confuse a reviewed, unchanged view with a DDL action.
    body["changed_view_count"] = len(changed)
    body["new_field_count"] = sum(view["new_field_count"] for view in changed)
    body["status"] = "published" if already else "ready"
  except (ConsumerKeyServingPublicationError, ConsumerKeyServingContractError) as exc:
    body["issues"].append({"reason": str(exc)})
  except Exception as exc:
    # Native SQL errors may contain the resolved runtime pepper.
    body["issues"].append({"reason": f"Serving publication review could not be completed ({type(exc).__name__})."})
  return _fingerprinted(body), candidates if "candidates" in locals() else {}, inspected if "inspected" in locals() else None


def review_consumer_key_serving_publication(**kwargs):
  return _review(**kwargs)[0]


def publish_consumer_key_serving(*, expected_fingerprint, dialect, engine, state_store,
    target_system_short, profile_name=None, state_path=None):
  """Re-review under the state writer lock, transact the native DDL, then
  advance only the published datasets. An interrupted cross-store transition
  leaves a durable recovery marker rather than claiming success.
  """
  if not expected_fingerprint or dialect.DIALECT_NAME not in {"duckdb", "mssql"}:
    raise ConsumerKeyServingPublicationError("Controlled Serving publication requires a reviewed DuckDB or SQL Server target and fingerprint.")
  mssql = dialect.DIALECT_NAME == "mssql"
  kwargs = dict(dialect=dialect, engine=engine, state_store=state_store,
    target_system_short=target_system_short, profile_name=profile_name, state_path=state_path)
  marker = publication_pending_path(state_store)
  result = {}

  def transform(recorded):
    review, candidates, inspected = _review(**kwargs)
    if review["status"] != "ready" or review["fingerprint"] != expected_fingerprint:
      raise ConsumerKeyServingPublicationError("Serving publication review changed or is not ready. Review again.")
    if recorded is None:
      raise ConsumerKeyServingPublicationError("An applied Architecture State is required.")
    declared = ArchitectureStateService().build_declared_state()
    projected = project_consumer_key_serving_state(state=declared, bindings=inspected["bindings"])
    architecture = inspected["architecture_preview"]
    if declared.fingerprint != architecture["declared_state_fingerprint"] or projected.fingerprint != architecture["projected_state_fingerprint"]:
      raise ConsumerKeyServingPublicationError("Serving metadata changed after review.")
    if architecture["reviewed_recorded_state_fingerprint"] != recorded.fingerprint:
      raise ConsumerKeyServingPublicationError("Applied Architecture State changed after review.")
    changed = {view["dataset_name"] for view in review["views"] if view["publication_action"] == "extend"}
    affected = {f"serving.{name}" for name in changed}
    if not affected or not affected <= set(recorded.datasets_by_key):
      raise ConsumerKeyServingPublicationError("The additive publication scope is invalid.")
    merged = replace(recorded, datasets=tuple(projected.datasets_by_key[ds.dataset_key]
      if ds.dataset_key in affected else ds for ds in recorded.datasets))
    schema = inspected["serving_schema"]
    # One native transaction for all affected views. Recheck candidate coverage
    # and physical base immediately before replacing anything.
    context = resolve_architecture_artifact_context(profile_name=profile_name, target_system_short=target_system_short)
    target_binding = inspected["target_binding"]
    if not mssql and engine.consumer_key_target_binding() != target_binding:
      raise ConsumerKeyServingPublicationError("Physical warehouse binding changed after review.")
    allocation_store = ConsumerKeyAllocationStateStore(
      state_path if state_path is not None else resolve_architecture_state_dir(context=context) / STATE_FILENAME,
      context_label=context.label, target_binding=target_binding)
    try:
      transaction_options = {"expected_target_binding": target_binding} if mssql else {}
      with allocation_store.locked(), engine.consumer_key_allocation_transaction(**transaction_options) as conn:
        # The allocation evidence must also match inside the very transaction
        # that publishes views, not merely in a preceding read transaction.
        physical = build_consumer_key_physical_preview(dialect=dialect)
        if physical["status"] != "preview":
          raise ConsumerKeyServingPublicationError("Mapping plan changed. Review again.")
        mapping_review = _allocation_plan(physical=physical, context_label=context.label,
          target_binding=target_binding, initialize=False,
          state=allocation_store.load(), allocator=dialect.get_consumer_key_allocator(conn))
        if (mapping_review["status"] != "no_changes"
            or mapping_review["fingerprint"] != inspected["allocation_preflight_fingerprint"]):
          raise ConsumerKeyServingPublicationError("Mapping evidence changed. Review again.")
        retained_keys = inspected.get("retained_mapping_keys", [])
        if retained_keys:
          retained_physical = build_consumer_key_applied_physical_preview(dialect=dialect, mapping_keys=retained_keys)
          if retained_physical["status"] != "preview":
            raise ConsumerKeyServingPublicationError("Retained mapping contract changed. Review again.")
          retained_review = _allocation_plan(physical=retained_physical, context_label=context.label,
            target_binding=target_binding, initialize=False,
            state=allocation_store.load(), allocator=dialect.get_consumer_key_allocator(conn))
          if (retained_review["status"] != "no_changes"
              or retained_review["fingerprint"] != inspected["retained_allocation_preflight_fingerprint"]):
            raise ConsumerKeyServingPublicationError("Retained mapping evidence changed. Review again.")
        inspected_views = []
        binding_coverage = {}
        view_identities = {}
        for view in inspected["views"]:
          name = view["dataset_name"]
          candidate = candidates[name]
          view_identities[name] = _verify_view(conn, dialect, schema, name, candidate["previous_select"])
          evidence, coverage, issues = _inspect_rendered_candidate(conn=conn, dialect=dialect, candidate=candidate)
          if issues or any(view.get(key) != value for key, value in evidence.items()):
            raise ConsumerKeyServingPublicationError(f"{name}: candidate evidence changed. Review again.")
          binding_coverage.update({(name, key): value for key, value in coverage.items()})
          inspected_views.append({**view, **evidence})
        for item in inspected["bindings"]:
          if item["coverage"] != binding_coverage.get((item["source_field"]["dataset_name"], item["proposed_field"])):
            raise ConsumerKeyServingPublicationError("Consumer Key coverage changed. Review again.")
        relationships, issues, status = _inspect_candidate_relationships(
          conn=conn, dialect=dialect, preview=inspected, candidates=candidates, inspected_views=inspected_views)
        if issues or status != "checked" or relationships != inspected["relationships"]:
          raise ConsumerKeyServingPublicationError("Relationship evidence changed. Review again.")
        # Detect metadata changes even if the derived aliases did not change.
        fresh, fresh_candidates = build_consumer_key_serving_render_preview(dialect=dialect, recorded=recorded)
        if (fresh["render_status"] != "rendered" or fresh_candidates != candidates
            or fresh["semantic_plan_fingerprint"] != inspected["semantic_plan_fingerprint"]
            or fresh["architecture_preview"]["projected_state_fingerprint"] != projected.fingerprint):
          raise ConsumerKeyServingPublicationError("Serving metadata changed. Review again.")
        # The marker is created exclusively and durably before any DDL. It is
        # deliberately retained on uncertainty, including transaction errors.
        marker.parent.mkdir(parents=True, exist_ok=True)
        with marker.open("x", encoding="utf-8") as f:
          json.dump({"review_fingerprint": expected_fingerprint,
            "target_context": inspected["target_context"], "target_binding": inspected["target_binding"],
            "previous_state_fingerprint": recorded.fingerprint, "next_state_fingerprint": merged.fingerprint,
            "views": [row for row in architecture["datasets"] if row["dataset_key"] in affected]}, f, indent=2)
          f.flush()
          os.fsync(f.fileno())
        for name, candidate in candidates.items():
          if name in changed:
            if mssql:
              dialect.get_consumer_key_serving_inspector(conn).alter_existing_view(
                schema=schema, name=name, select=candidate["select"], expected_object_id=view_identities[name])
            else:
              conn.execute(dialect.render_create_or_replace_view(schema=schema, view=name, select_sql=candidate["select"]))
        for name, candidate in candidates.items():
          actual_identity = _verify_view(conn, dialect, schema, name, candidate["select"])
          if mssql and actual_identity != view_identities[name]:
            raise ConsumerKeyServingPublicationError(f"{name}: native view identity changed during publication.")
        fresh, fresh_candidates = build_consumer_key_serving_render_preview(dialect=dialect, recorded=recorded)
        if (fresh["render_status"] != "rendered" or fresh_candidates != candidates
            or fresh["semantic_plan_fingerprint"] != inspected["semantic_plan_fingerprint"]
            or fresh["architecture_preview"]["projected_state_fingerprint"] != projected.fingerprint):
          raise ConsumerKeyServingPublicationError("Serving metadata changed during publication.")
    except ConsumerKeyServingPublicationError:
      raise
    except NativeConsumerKeyServingError as exc:
      raise ConsumerKeyServingPublicationError(str(exc)) from None
    except Exception as exc:
      raise ConsumerKeyServingPublicationError(
        f"Native Serving publication stopped ({type(exc).__name__}). Review pending evidence before retrying.") from None
    result.update(status="published", views=[view for view in review["views"] if view["dataset_name"] in changed],
      previous_state_fingerprint=recorded.fingerprint, applied_state_fingerprint=merged.fingerprint)
    return merged

  state_store.update(transform)
  # Only remove the marker after the applied state was durably advanced.
  marker.unlink()
  return _fingerprinted(result)


def _retirement_candidates(*, dialect, recorded):
  """Derive exact unused applied aliases, independently of physical availability.

  The whole reviewed delta is removal-only. A blocked/incomplete demand plan
  or not-yet-published demand is never authority to remove a field.
  """
  from collections import defaultdict
  from metadata.architecture.consumer_key_serving import (
    proposed_field_name, project_applied_consumer_key_state,
    resolve_applied_consumer_key_bindings, preview_consumer_key_serving_architecture,
  )
  from metadata.models import TargetDataset
  from metadata.generation.security import get_runtime_pepper
  from metadata.rendering.renderer import get_effective_materialization, render_select_for_target
  from metadata.services.consumer_key_planning import build_consumer_key_plan
  from metadata.services.consumer_key_serving_preview import resolve_applied_serving_locations
  from metadata.promotion.canonical import canonical_sha256

  plan = build_consumer_key_plan()
  demand = plan.to_payload()
  body = {"status": "no_retained_fields", "issues": [], "views": [], "bindings": [],
    "retired_field_count": 0, "semantic_plan_fingerprint": demand["fingerprint"],
    "recorded_state_fingerprint": recorded.fingerprint if recorded else None}
  if recorded is None:
    return body, {}, recorded
  if plan.status not in {"planned", "disabled", "no_demand"} or any(
    item["mapping_state"] != "registered" for item in demand["mappings"]
  ):
    raise ConsumerKeyServingPublicationError("Complete the current Consumer Key demand review before retirement.")
  wanted = {(field["dataset_name"], proposed_field_name(mapping_key=mapping["mapping_key"],
    column_key=field["column_key"])) for mapping in demand["mappings"]
    for field in [item["field"] for item in mapping["dimension_bindings"]] + list(mapping["fact_fields"])}
  declared = ArchitectureStateService().build_declared_state()
  applied = resolve_applied_consumer_key_bindings(declared=declared, recorded=recorded)
  def identity(item):
    return item["source_field"]["dataset_name"], item["proposed_field"]
  if not wanted <= {identity(item) for item in applied}:
    raise ConsumerKeyServingPublicationError("Publish all newly demanded Consumer Key fields before retirement.")
  removed = [item for item in applied if identity(item) not in wanted]
  if not removed:
    return body, {}, recorded
  operational = project_applied_consumer_key_state(declared=declared, recorded=recorded, bindings=applied)
  remaining = [item for item in applied if identity(item) in wanted]
  projected = project_consumer_key_serving_state(state=declared, bindings=remaining)
  architecture = preview_consumer_key_serving_architecture(state=operational, bindings=remaining)
  scope = {name for name, _ in map(identity, removed)}
  affected = {f"serving.{name}" for name in scope}
  if ({(item["dataset_key"], item["column_name"]) for item in architecture["column_changes"]}
      != {(f"serving.{name}", alias) for name, alias in map(identity, removed)}
      or any(item["change_type"] != "COLUMN_REMOVED" for item in architecture["column_changes"])
      or {item["dataset_key"] for item in architecture["migration_actions"]} != affected):
    raise ConsumerKeyServingPublicationError("Retirement must remove only the exact reviewed unused generated fields.")
  if any(recorded.datasets_by_key[key].fingerprint != operational.datasets_by_key[key].fingerprint for key in affected):
    raise ConsumerKeyServingPublicationError("Complete ordinary Serving reconciliation before retiring its generated fields.")
  resolved, _ = resolve_applied_serving_locations(dialect=dialect, bindings=[
    item for item in applied if identity(item)[0] in scope])
  by_dataset = defaultdict(list)
  for item in resolved:
    by_dataset[identity(item)[0]].append(item)
  candidates = {}
  try:
    pepper = get_runtime_pepper()
  except ValueError:
    pepper = None
  secret = dialect.render_literal(pepper) if pepper else None
  def sql_fingerprint(sql):
    return canonical_sha256(sql.replace(secret, "'<runtime-pepper>'") if secret else sql)

  for name in sorted(scope):
    td = TargetDataset.objects.select_related("target_schema").get(
      active=True, target_schema__short_name="serving", target_dataset_name=name)
    if get_effective_materialization(td) != "view":
      raise ConsumerKeyServingPublicationError(f"{name}: retirement requires a managed Serving view.")
    base = render_select_for_target(td, dialect).strip().removesuffix(";").rstrip()
    old = by_dataset[name]
    kept = [item for item in old if identity(item) in wanted]
    retired = [item for item in old if identity(item) not in wanted]
    previous = dialect.render_consumer_key_serving_projection(select_sql=base, bindings=old)
    candidate = dialect.render_consumer_key_serving_projection(select_sql=base, bindings=kept)
    schema = td.target_schema.schema_name
    aliases = [item["proposed_field"] for item in retired]
    candidates[name] = {"schema": schema, "previous": previous, "select": candidate, "removed": aliases}
    body["views"].append({"dataset_name": name, "schema_name": schema,
      "retired_fields": aliases, "retired_field_count": len(aliases),
      "remaining_field_count": len(kept), "previous_select_fingerprint": sql_fingerprint(previous),
      "candidate_select_fingerprint": sql_fingerprint(candidate)})
    body["bindings"].extend({"dataset_name": name, "column_name": item["source_field"]["column_name"],
      "proposed_field": item["proposed_field"], "owner": item["owner"]} for item in retired)
  merged = replace(recorded, datasets=tuple(projected.datasets_by_key[ds.dataset_key]
    if ds.dataset_key in affected else ds for ds in recorded.datasets))
  body.update(status="ready", retired_field_count=len(removed),
    mapping_keys=sorted({item["mapping_key"] for item in resolved}),
    next_state_fingerprint=merged.fingerprint, declared_state_fingerprint=declared.fingerprint)
  return body, candidates, merged


def _verify_retirement_candidate(conn, dialect, name, candidate):
  """Prove that the candidate loses only the requested columns, not rows/values."""
  schema = candidate["schema"]
  if dialect.DIALECT_NAME == "mssql":
    try:
      return dialect.get_consumer_key_serving_inspector(conn).verify_retirement_candidate(
        schema=schema, name=name, previous=candidate["previous"],
        select=candidate["select"], removed=candidate["removed"])
    except NativeConsumerKeyServingError as exc:
      raise ConsumerKeyServingPublicationError(str(exc)) from None
  _verify_view(conn, dialect, schema, name, candidate["previous"])
  old_shape = _candidate_shape(conn, candidate["previous"])
  removed = set(candidate["removed"])
  expected = [(column, datatype) for column, datatype in old_shape if column not in removed]
  if not removed <= {column for column, _ in old_shape} or not expected or (
      _candidate_shape(conn, candidate["select"]) != expected):
    raise ConsumerKeyServingPublicationError(f"{name}: retirement would change more than the reviewed generated fields.")
  fields = ", ".join(dialect.quote_ident(column) for column, _ in expected)
  old_projection = f"SELECT {fields} FROM {_relation(dialect, schema, name)}"
  new_projection = candidate["select"]
  for left, right in ((old_projection, new_projection), (new_projection, old_projection)):
    if conn.execute(f"SELECT 1 FROM (({left}) EXCEPT ALL ({right})) AS difference LIMIT 1").fetchone():
      raise ConsumerKeyServingPublicationError(f"{name}: retirement would change remaining rows or field values.")
  return int(conn.execute(f"SELECT count(*) FROM ({new_projection}) AS preserved_rows").fetchone()[0]), None


def _review_retirement_native(*, body, candidates, dialect, conn, allocation_store, context, target_binding):
  physical = build_consumer_key_applied_physical_preview(dialect=dialect, mapping_keys=body["mapping_keys"])
  if physical["status"] != "preview":
    raise ConsumerKeyServingPublicationError("Published mapping contracts could not be resolved before retirement.")
  mapping_review = _allocation_plan(physical=physical, context_label=context.label,
    target_binding=target_binding, initialize=False,
    state=allocation_store.load(), allocator=dialect.get_consumer_key_allocator(conn))
  if mapping_review["status"] != "no_changes":
    raise ConsumerKeyServingPublicationError("Published mapping evidence is not verified. Complete ordinary refresh or recovery before retirement.")
  views, identities = [], {}
  for view in body["views"]:
    name = view["dataset_name"]
    count, identity = _verify_retirement_candidate(conn, dialect, name, candidates[name])
    identities[name] = identity
    views.append({**view, "candidate_row_count": count})
  result = {**body, "target_context": context.label,
    "target_binding": target_binding, "allocation_preflight_fingerprint": mapping_review["fingerprint"],
    "views": views}
  return _fingerprinted(result), identities


def _retirement_allocation_store(*, engine, target_system_short, profile_name, state_path):
  context = resolve_architecture_artifact_context(profile_name=profile_name, target_system_short=target_system_short)
  target_binding = engine.consumer_key_target_binding()
  return context, ConsumerKeyAllocationStateStore(
    state_path if state_path is not None else resolve_architecture_state_dir(context=context) / STATE_FILENAME,
    context_label=context.label, target_binding=target_binding), target_binding


def review_consumer_key_serving_retirement(*, dialect, engine, state_store,
    target_system_short, profile_name=None, state_path=None):
  """Read-only global review, including views entirely outside current demand."""
  body = {"status": "blocked", "views": [], "bindings": [], "issues": [], "retired_field_count": 0}
  try:
    if dialect.DIALECT_NAME not in {"duckdb", "mssql"}:
      raise ConsumerKeyServingPublicationError("Controlled retirement requires a DuckDB or SQL Server target.")
    recorded = read_applied_consumer_key_baseline(state_store)
    body, candidates, _ = _retirement_candidates(dialect=dialect, recorded=recorded)
    if body["status"] != "ready":
      return _fingerprinted(body)
    context, allocation_store, target_binding = _retirement_allocation_store(engine=engine, target_system_short=target_system_short,
      profile_name=profile_name, state_path=state_path)
    transaction_options = {"expected_target_binding": target_binding} if dialect.DIALECT_NAME == "mssql" else {}
    with allocation_store.locked(), engine.consumer_key_allocation_transaction(**transaction_options) as conn:
      reviewed, _ = _review_retirement_native(body=body, candidates=candidates, dialect=dialect, conn=conn,
        allocation_store=allocation_store, context=context, target_binding=target_binding)
      fresh, fresh_candidates, _ = _retirement_candidates(dialect=dialect, recorded=read_applied_consumer_key_baseline(state_store))
      if fresh != body or fresh_candidates != candidates:
        raise ConsumerKeyServingPublicationError("Consumer Key retirement scope changed during review.")
      return reviewed
  except (ConsumerKeyServingPublicationError, ConsumerKeyServingContractError) as exc:
    reason = str(exc)
  except Exception as exc:
    reason = f"Serving retirement review could not be completed ({type(exc).__name__}). Review the applied target and mapping evidence."
  return _fingerprinted({**body, "status": "blocked", "issues": [{"reason": reason}]})


def retire_consumer_key_serving(*, expected_fingerprint, dialect, engine, state_store,
    target_system_short, profile_name=None, state_path=None):
  """Explicit removal-only native transaction; never delete mapping tables or rows."""
  marker = publication_pending_path(state_store)
  result = {}
  if not expected_fingerprint or dialect.DIALECT_NAME not in {"duckdb", "mssql"}:
    raise ConsumerKeyServingPublicationError("Retirement requires a reviewed DuckDB or SQL Server target and fingerprint.")
  mssql = dialect.DIALECT_NAME == "mssql"
  def transform(recorded):
    if recorded is None or marker.exists():
      raise ConsumerKeyServingPublicationError("An existing, certain applied Architecture State is required.")
    try:
      body, candidates, merged = _retirement_candidates(dialect=dialect, recorded=recorded)
    except (ConsumerKeyServingPublicationError, ConsumerKeyServingContractError):
      raise
    except Exception as exc:
      raise ConsumerKeyServingPublicationError(f"Retirement scope could not be resolved ({type(exc).__name__}).") from None
    if body["status"] != "ready":
      raise ConsumerKeyServingPublicationError("Serving retirement review changed or is not ready. Review again.")
    context, allocation_store, target_binding = _retirement_allocation_store(engine=engine, target_system_short=target_system_short,
      profile_name=profile_name, state_path=state_path)
    try:
      transaction_options = {"expected_target_binding": target_binding} if mssql else {}
      with allocation_store.locked(), engine.consumer_key_allocation_transaction(**transaction_options) as conn:
        review, view_identities = _review_retirement_native(body=body, candidates=candidates, dialect=dialect, conn=conn,
          allocation_store=allocation_store, context=context, target_binding=target_binding)
        if review["fingerprint"] != expected_fingerprint:
          raise ConsumerKeyServingPublicationError("Serving retirement review changed. Review again.")
        fresh, fresh_candidates, _ = _retirement_candidates(dialect=dialect, recorded=recorded)
        if fresh != body or fresh_candidates != candidates:
          raise ConsumerKeyServingPublicationError("Consumer Key retirement scope changed. Review again.")
        marker.parent.mkdir(parents=True, exist_ok=True)
        with marker.open("x", encoding="utf-8") as f:
          json.dump({"action": "retire", "review_fingerprint": expected_fingerprint,
            "target_context": review["target_context"], "target_binding": review["target_binding"],
            "previous_state_fingerprint": recorded.fingerprint, "next_state_fingerprint": merged.fingerprint,
            "views": review["views"]}, f, indent=2)
          f.flush()
          os.fsync(f.fileno())
        for name, candidate in candidates.items():
          if mssql:
            dialect.get_consumer_key_serving_inspector(conn).alter_existing_view(
              schema=candidate["schema"], name=name, select=candidate["select"], expected_object_id=view_identities[name])
          else:
            conn.execute(dialect.render_create_or_replace_view(schema=candidate["schema"], view=name,
              select_sql=candidate["select"]))
        for name, candidate in candidates.items():
          identity = _verify_view(conn, dialect, candidate["schema"], name, candidate["select"])
          if mssql and identity != view_identities[name]:
            raise ConsumerKeyServingPublicationError(f"{name}: native view identity changed during retirement.")
        fresh, fresh_candidates, _ = _retirement_candidates(dialect=dialect, recorded=recorded)
        if fresh != body or fresh_candidates != candidates:
          raise ConsumerKeyServingPublicationError("Consumer Key retirement scope changed during execution.")
    except ConsumerKeyServingPublicationError:
      raise
    except NativeConsumerKeyServingError as exc:
      raise ConsumerKeyServingPublicationError(str(exc)) from None
    except Exception as exc:
      raise ConsumerKeyServingPublicationError(
        f"Native Serving retirement stopped ({type(exc).__name__}). Review pending evidence before retrying.") from None
    result.update(status="retired", views=review["views"], retired_field_count=body["retired_field_count"],
      previous_state_fingerprint=recorded.fingerprint, applied_state_fingerprint=merged.fingerprint)
    return merged
  state_store.update(transform)
  marker.unlink()
  return _fingerprinted(result)
