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
from contextlib import contextmanager
import re
from time import perf_counter

from django.db import transaction

from metadata.architecture.consumer_key_serving import (
  preview_consumer_key_serving_architecture, inspect_recorded_serving_baseline, proposed_field_name,
  project_consumer_key_serving_state, project_applied_consumer_key_state,
  resolve_applied_consumer_key_bindings,
)
from metadata.architecture.paths import resolve_architecture_artifact_context, resolve_architecture_state_dir
from metadata.architecture.service import ArchitectureStateService
from metadata.architecture.store import ArchitectureStateStore
from metadata.generation.security import get_runtime_pepper
from metadata.models import TargetColumn, TargetDataset, TargetSchema
from metadata.rendering.renderer import get_effective_materialization, render_select_for_target
from metadata.promotion.canonical import canonical_sha256, canonicalize_metadata_value
from metadata.services.consumer_key_allocation import (
  allocate_duckdb_consumer_keys, allocate_mssql_consumer_keys, verify_applied_consumer_keys,
  _plan as _allocation_plan,
)
from metadata.services.consumer_key_allocation_state import STATE_FILENAME, ConsumerKeyAllocationStateStore
from metadata.rendering.dialects.consumer_keys.base import NativeConsumerKeyServingError
from metadata.services.consumer_key_physical import build_consumer_key_physical_preview, build_consumer_key_applied_physical_preview
from metadata.services.consumer_key_planning import build_consumer_key_plan


class ConsumerKeyServingPreviewError(ValueError):
  """Serving binding/coverage preview cannot be completed."""


def _fingerprinted(payload):
  return canonicalize_metadata_value({**payload, "fingerprint": canonical_sha256(payload)})


def build_serving_binding_preview(semantic, physical, *, serving_schema, declared_columns):
  """Pure plan for the prospective generated fields and relationship bindings."""
  payload = {
    "serving_plan_version": 1,
    "status": physical["status"], "issues": list(physical["issues"]),
    "semantic_plan_fingerprint": semantic["fingerprint"], "physical_plan_fingerprint": physical["fingerprint"],
    "dialect": physical["dialect"], "serving_schema": serving_schema,
    "bindings": [], "relationships": [], "binding_count": 0,
    "coverage_status": "not_inspected", "serving_changed": False, "export_changed": False,
  }
  if physical["status"] != "preview":
    return _fingerprinted(payload)
  if physical["semantic_plan_fingerprint"] != semantic["fingerprint"]:
    raise ConsumerKeyServingPreviewError("Semantic demand changed while constructing the Serving preview.")
  if not serving_schema:
    payload["status"] = "blocked"
    payload["issues"].append({"code": "serving_schema_missing", "reason": "No Serving schema is declared."})
    return _fingerprinted(payload)

  physical_by_mapping = {item["mapping_key"]: item for item in physical["mappings"]}
  bindings = {}
  owner_to_mapping = {}
  claimed = defaultdict(set)
  for mapping in semantic["mappings"]:
    key = mapping["mapping_key"]
    target = physical_by_mapping[key]
    owner_to_mapping[mapping["owner"]["column_key"]] = key
    fields = [(item["field"], "dimension") for item in mapping["dimension_bindings"]]
    fields += [(field, "fact") for field in mapping["fact_fields"]]
    for field, role in fields:
      identity = (key, field["column_key"])
      alias = proposed_field_name(mapping_key=key, column_key=field["column_key"])
      if identity not in bindings:
        bindings[identity] = {
          "mapping_key": key, "owner": target["owner"]["dataset_name"],
          "source_field": field, "proposed_field": alias, "datatype": "BIGINT",
          "join": "left", "mapping_schema": target["schema_name"], "mapping_table": target["table_name"],
          "roles": [],
        }
      if role not in bindings[identity]["roles"]:
        bindings[identity]["roles"].append(role)
      claimed[(field["dataset_name"].casefold(), alias.casefold())].add(identity)

  for binding in bindings.values():
    field = binding["source_field"]
    alias = binding["proposed_field"]
    names = declared_columns.get(field["dataset_name"])
    if names is None or field["column_name"] not in names:
      payload["issues"].append({"code": "serving_field_missing",
        "reason": f"Declared Serving field {field['dataset_name']}.{field['column_name']} no longer resolves."})
    elif alias.casefold() in {name.casefold() for name in names}:
      payload["issues"].append({"code": "generated_field_collision",
        "reason": f"Proposed Consumer Key field {field['dataset_name']}.{alias} conflicts with a declared field."})
    if len(claimed[(field["dataset_name"].casefold(), alias.casefold())]) > 1:
      payload["issues"].append({"code": "generated_field_collision",
        "reason": f"More than one Consumer Key binding claims {field['dataset_name']}.{alias}."})
    binding["roles"].sort()

  for relationship in semantic["relationships"]:
    entry = {
      "model_key": relationship["model_key"], "model_name": relationship["model_name"],
      "relationship_key": relationship["relationship_key"], "relationship_name": relationship["relationship_name"],
      "dimension_name": relationship["dimension_name"], "state": relationship["state"],
      "reason": relationship["reason"],
    }
    if relationship["state"] == "planned":
      mapping_key = owner_to_mapping[relationship["owner_column_key"]]
      fact = bindings[(mapping_key, relationship["fact_field"]["column_key"])]
      dimension = bindings[(mapping_key, relationship["dimension_field"]["column_key"])]
      entry.update(mapping_key=mapping_key, fact_dataset=fact["source_field"]["dataset_name"],
        fact_field=fact["proposed_field"], dimension_dataset=dimension["source_field"]["dataset_name"],
        dimension_field=dimension["proposed_field"])
    payload["relationships"].append(entry)

  payload["bindings"] = sorted(bindings.values(), key=lambda item: (
    item["source_field"]["dataset_name"].casefold(), item["source_field"]["column_name"].casefold(), item["mapping_key"]))
  payload["binding_count"] = len(bindings)
  payload["status"] = "blocked" if payload["issues"] else "preview"
  return _fingerprinted(payload)


@transaction.atomic
def build_consumer_key_serving_preview(*, dialect):
  semantic = build_consumer_key_plan().to_payload()
  physical = build_consumer_key_physical_preview(dialect=dialect)
  serving_schema = TargetSchema.objects.filter(short_name="serving").values_list("schema_name", flat=True).first()
  columns = defaultdict(set)
  for dataset_name, column_name in TargetColumn.objects.filter(
      target_dataset__active=True, target_dataset__target_schema__short_name="serving",
  ).values_list("target_dataset__target_dataset_name", "target_column_name"):
    columns[dataset_name].add(column_name)
  return build_serving_binding_preview(semantic, physical,
    serving_schema=serving_schema, declared_columns=columns)


def inspect_duckdb_serving_coverage(*, preview, dialect, engine, target_system_short,
    profile_name=None, state_path=None):
  """Read actual published Serving values; do not generate or replace views.

  Mapping readiness is inspected first. These development measurements do not
  authorize deployment; the later rendering path needs its own fresh guards.
  """
  if preview["status"] != "preview":
    return preview
  if dialect.DIALECT_NAME != "duckdb":
    raise ConsumerKeyServingPreviewError("Physical coverage preview is currently supported only for DuckDB.")
  allocation = allocate_duckdb_consumer_keys(dialect=dialect, engine=engine,
    target_system_short=target_system_short, profile_name=profile_name, state_path=state_path)
  body = {key: value for key, value in preview.items() if key != "fingerprint"}
  body["allocation_preflight_fingerprint"] = allocation["fingerprint"]
  if (allocation["status"] != "no_changes"
      or allocation["physical_plan_fingerprint"] != preview["physical_plan_fingerprint"]):
    body["coverage_status"] = "mapping_preflight_required"
    body["issues"] = list(body["issues"]) + list(allocation.get("issues", ())) + [{"code": "mapping_preflight_required",
      "reason": "Verify or refresh the currently demanded mappings before inspecting Serving coverage."}]
    return _fingerprinted(body)

  q = dialect.quote_ident
  inspected = []
  issues = []
  with engine.consumer_key_allocation_transaction() as conn:
    for binding in preview["bindings"]:
      field = binding["source_field"]
      source = f"{q(preview['serving_schema'])}.{q(field['dataset_name'])}"
      mapping = f"{q(binding['mapping_schema'])}.{q(binding['mapping_table'])}"
      column = f"s.{q(field['column_name'])}"
      row = dict(binding)
      try:
        # Mapping uniqueness has already been checked by the native preflight.
        # NOT EXISTS is used rather than a value-producing join: probe counts
        # are not inflated by an unexpected mapping duplicate.
        counts = conn.execute(f"""
          SELECT count(*),
            count(*) FILTER (WHERE source_hash IS NULL),
            count(DISTINCT source_hash),
            count(*) FILTER (WHERE source_hash IS NOT NULL AND NOT mapped),
            count(DISTINCT source_hash) FILTER (WHERE source_hash IS NOT NULL AND NOT mapped)
          FROM (
            SELECT {column} AS source_hash,
              EXISTS (SELECT 1 FROM {mapping} AS m WHERE m.hash_key = {column}) AS mapped
            FROM {source} AS s
          ) AS coverage
        """).fetchone()
        total, nulls, distinct, unmapped, unmapped_distinct = map(int, counts)
        duplicates = total - nulls - distinct
        row["coverage"] = {
          "rows": total, "null_source_rows": nulls, "distinct_non_null_hashes": distinct,
          "unmapped_non_null_rows": unmapped, "unmapped_distinct_hashes": unmapped_distinct,
          "duplicate_non_null_rows": duplicates,
        }
        if unmapped:
          issues.append({"code": "unmapped_non_null_hashes",
            "reason": f"{field['dataset_name']}.{field['column_name']} → {binding['owner']}: {unmapped} non-null rows have no mapping."})
        if "dimension" in binding["roles"] and (nulls or duplicates):
          issues.append({"code": "dimension_key_not_unique_non_null",
            "reason": f"{field['dataset_name']}.{field['column_name']}: the published Dimension identity is not unique and non-null."})
      except Exception as exc:
        # Do not silently skip an unavailable published object or a failed
        # native probe; no readiness claim is made for an incomplete preview.
        row["coverage"] = None
        issues.append({"code": "coverage_probe_failed",
          "reason": f"{field['dataset_name']}.{field['column_name']}: {exc}"})
      inspected.append(row)
  body["bindings"] = inspected
  body["issues"] = list(body["issues"]) + issues
  body["coverage_status"] = ("incomplete" if any(item["code"] == "coverage_probe_failed" for item in issues)
    else "gaps_detected" if issues else "checked")
  body["target_context"] = allocation["target_context"]
  body["target_binding"] = allocation["target_binding"]
  return _fingerprinted(body)


# Rendering is deliberately separate from deployment. The SQL below is the
# prospective view definition; it must not be executed as DDL by this service.
def additive_serving_bindings(*, demanded, applied):
  """Keep the exact published order, append only newly demanded aliases.

  Entirely undemanded views stay outside this publication. Existing fields in
  a demanded view are preserved even when their semantic demand disappeared.
  The applied sequence is already uniquely resolved against registered keys.
  """
  def identity(item):
    return item["source_field"]["dataset_name"], item["proposed_field"]

  wanted = {identity(item): item for item in demanded}
  if len(wanted) != len(demanded):
    raise ConsumerKeyServingPreviewError("Duplicate demanded Consumer Key field.")
  scope = {name for name, _ in wanted}
  previous = defaultdict(list)
  union = []
  for old in applied:
    name, alias = identity(old)
    if name not in scope:
      continue
    previous[name].append(old)
    current = wanted.pop((name, alias), None)
    if current is not None:
      fields = ("mapping_key", "source_field", "datatype", "proposed_field", "mapping_schema", "mapping_table")
      if any(current[key] != old[key] for key in fields):
        raise ConsumerKeyServingPreviewError("A demanded Consumer Key conflicts with its published binding.")
      union.append({**current, "publication_state": "existing"})
    else:
      union.append({**old, "roles": [], "publication_state": "retained"})
  union.extend({**item, "publication_state": "new"} for item in wanted.values())
  return union, previous


@transaction.atomic
def build_consumer_key_serving_render_preview(*, dialect, recorded=None):
  preview = build_consumer_key_serving_preview(dialect=dialect)
  body = {key: value for key, value in preview.items() if key != "fingerprint"}
  body["render_status"] = preview["status"]
  body["coverage_source"] = "candidate_select"
  body["views"] = []
  body["view_count"] = 0
  body["relationship_coverage_status"] = "not_inspected"
  body["architecture_preview"] = None
  body["deployment_preflight"] = "not_inspected"
  candidates = {}
  if preview["status"] != "preview":
    return _fingerprinted(body), candidates
  if dialect.DIALECT_NAME not in {"duckdb", "mssql"}:
    body["render_status"] = "unsupported"
    body["issues"] = list(body["issues"]) + [{"code": "serving_render_unsupported",
      "reason": "Consumer Key Serving candidate rendering and inspection require a DuckDB or SQL Server target."}]
    return _fingerprinted(body), candidates

  declared = ArchitectureStateService().build_declared_state()
  demanded = preview["bindings"]
  body["demanded_state_fingerprint"] = project_consumer_key_serving_state(
    state=declared, bindings=demanded).fingerprint
  previous = {}
  operational = None
  if recorded is not None:
    applied = resolve_applied_consumer_key_bindings(declared=declared, recorded=recorded)
    operational = project_applied_consumer_key_state(declared=declared, recorded=recorded, bindings=applied)
    # Resolve only the retained namespaces used in the reviewed views, not
    # every historical mapping in the warehouse.
    scope = {item["source_field"]["dataset_name"] for item in demanded}
    resolved, _ = resolve_applied_serving_locations(dialect=dialect, bindings=[
      item for item in applied if item["source_field"]["dataset_name"] in scope])
    body["bindings"], previous = additive_serving_bindings(demanded=demanded, applied=resolved)
    body["binding_count"] = len(body["bindings"])
    body["retained_mapping_keys"] = sorted(
      {item["mapping_key"] for item in body["bindings"]} - {item["mapping_key"] for item in demanded})
  by_dataset = defaultdict(list)
  for binding in body["bindings"]:
    by_dataset[binding["source_field"]["dataset_name"]].append(binding)

  # The canonical renderer can resolve the runtime hash pepper. Never export
  # its resolved literal or include it in a diagnostic exception. Keep native
  # candidate SQL in memory only if its presentation must be withheld.
  try:
    pepper = get_runtime_pepper()
  except ValueError:
    pepper = None
  secret_literal = dialect.render_literal(pepper) if pepper else None

  for dataset_name, bindings in sorted(by_dataset.items()):
    try:
      target = TargetDataset.objects.select_related("target_schema").get(
        active=True, target_schema__short_name="serving", target_dataset_name=dataset_name,
      )
      if target.target_schema.schema_name != preview["serving_schema"]:
        raise ConsumerKeyServingPreviewError("Serving schema changed during candidate rendering.")
      if get_effective_materialization(target) != "view":
        body["issues"] = list(body["issues"]) + [{"code": "serving_view_required",
          "reason": f"{dataset_name}: Consumer Key projection requires a managed Serving view."}]
        continue
      base = render_select_for_target(target, dialect).strip().removesuffix(";").rstrip()
      candidate = dialect.render_consumer_key_serving_projection(select_sql=base, bindings=bindings)
      ddl = dialect.render_create_or_replace_view(schema=preview["serving_schema"],
        view=dataset_name, select_sql=candidate)
      # A resolved pepper is never necessary for understanding the projection.
      # Do not export SQL for this dataset when we cannot safely display it.
      withheld = bool(secret_literal and secret_literal in ddl)
      candidates[dataset_name] = {"base": base, "select": candidate, "bindings": bindings}
      if recorded is not None:
        old = previous.get(dataset_name, [])
        candidates[dataset_name]["previous_select"] = (
          dialect.render_consumer_key_serving_projection(select_sql=base, bindings=old) if old else base)
      body["views"].append({
        "dataset_name": dataset_name,
        "schema_name": preview["serving_schema"],
        "generated_fields": [binding["proposed_field"] for binding in bindings],
        "view_sql": None if withheld else ddl,
        "sql_withheld": withheld,
        # Bind the reviewed SQL shape even when the presentation is withheld.
        # Do not expose a digest of a resolved secret literal.
        "candidate_sql_fingerprint": canonical_sha256(
          ddl.replace(secret_literal, "'<runtime-pepper>'") if withheld else ddl),
        "inspection_status": "not_inspected",
        **({"new_field_count": sum(b["publication_state"] == "new" for b in bindings),
          "retained_field_count": sum(b["publication_state"] == "retained" for b in bindings),
          "publication_action": "extend" if any(b["publication_state"] == "new" for b in bindings) else "unchanged"}
          if recorded is not None else {}),
      })
    except Exception as exc:
      body["issues"] = list(body["issues"]) + [{"code": "serving_render_failed",
        "reason": f"{dataset_name}: canonical Serving candidate could not be rendered ({type(exc).__name__}). Review the declared dataset."}]
  body["view_count"] = len(body["views"])
  body["render_status"] = "blocked" if body["issues"] else "rendered"
  if body["render_status"] == "rendered":
    try:
      body["architecture_preview"] = preview_consumer_key_serving_architecture(
        state=declared, bindings=body["bindings"], operational=operational)
      if recorded is not None:
        body["architecture_preview"]["reviewed_recorded_state_fingerprint"] = recorded.fingerprint
    except Exception as exc:
      body["architecture_preview"] = {"status": "blocked", "recorded_state_changed": False}
      body["issues"] = list(body["issues"]) + [{"code": "serving_architecture_preview_failed",
        "reason": f"Could not derive the managed Serving view change plan ({type(exc).__name__})."}]
      body["deployment_preflight"] = "blocked"
  return _fingerprinted(body), candidates


def _candidate_shape(conn, sql):
  result = conn.execute(f"SELECT * FROM (\n{sql}\n) AS candidate_shape LIMIT 0")
  return [(str(item[0]), str(item[1]).upper()) for item in result.description]


def _inspect_rendered_candidate(*, conn, dialect, candidate):
  """Inspect the actual generated SELECT, including every projected key."""
  base = candidate["base"]
  select = candidate["select"]
  bindings = candidate["bindings"]
  # Do not invent load-specific values for an otherwise non-executable preview.
  if re.search(r"\{\{?\s*(?:load_timestamp|load_run_id|DELTA_CUTOFF)\s*\}?\}", base, re.I):
    raise ConsumerKeyServingPreviewError("Runtime placeholders require the normal controlled load context.")
  fields = [binding["proposed_field"] for binding in bindings]
  extras = None
  if dialect.DIALECT_NAME == "mssql":
    native = dialect.get_consumer_key_serving_inspector(conn)
    base_shape, candidate_shape = native.inspect_projection_shape(base=base, select=select, bindings=bindings)
    base_rows, counts, extras = native.candidate_counts(base=base, select=select, bindings=bindings)
  else:
    base_shape = _candidate_shape(conn, base)
    candidate_shape = _candidate_shape(conn, select)
    expected_shape = base_shape + [(name, "BIGINT") for name in fields]
    if candidate_shape != expected_shape:
      raise ConsumerKeyServingPreviewError("Candidate projection does not preserve the original schema and append exactly the requested BIGINT fields.")
    base_rows = int(conn.execute(f"SELECT count(*) FROM (\n{base}\n) AS base_rows").fetchone()[0])
    q = dialect.quote_ident
    aggregates = ["count(*)"]
    for binding in bindings:
      source = f"s.{q(binding['source_field']['column_name'])}"
      projected = f"s.{q(binding['proposed_field'])}"
      aggregates.extend((
        f"count(*) FILTER (WHERE {source} IS NULL)",
        f"count(DISTINCT {source})",
        f"count(*) FILTER (WHERE {source} IS NOT NULL AND {projected} IS NULL)",
        f"count(DISTINCT {source}) FILTER (WHERE {projected} IS NULL)",
        f"count(DISTINCT {projected})",
        f"count(*) FILTER (WHERE {source} IS NULL AND {projected} IS NOT NULL)",
      ))
    counts = list(map(int, conn.execute(
      "SELECT " + ", ".join(aggregates) + f" FROM (\n{select}\n) AS s",
    ).fetchone()))
  rows = counts[0]
  coverage = {}
  issues = []
  if rows != base_rows:
    issues.append({"code": "serving_row_count_changed",
      "reason": f"Candidate has {rows} rows; original SELECT has {base_rows}."})
  for index, binding in enumerate(bindings):
    nulls, distinct, missing, missing_distinct, distinct_keys, unexpected = counts[1+index*6:7+index*6]
    duplicates = rows - nulls - distinct
    coverage[binding["proposed_field"]] = {
      "rows": rows, "null_source_rows": nulls, "distinct_non_null_hashes": distinct,
      "unmapped_non_null_rows": missing, "unmapped_distinct_hashes": missing_distinct,
      "duplicate_non_null_rows": duplicates, "distinct_non_null_consumer_keys": distinct_keys,
      "unexpected_keys_for_null_hash": unexpected,
    }
    field = binding["source_field"]
    label = f"{field['dataset_name']}.{field['column_name']} → {binding['owner']}"
    if extras is not None:
      extra = extras[index]
      coverage[binding["proposed_field"]].update(extra)
      if extra["invalid_non_null_hash_rows"]:
        issues.append({"code": "invalid_non_null_hashes",
          "reason": f"{label}: {extra['invalid_non_null_hash_rows']} non-null source rows are not exact SHA-256 values."})
      if extra["native_distinct_non_null_hashes"] != distinct:
        issues.append({"code": "native_hash_equality_changed",
          "reason": f"{label}: native and exact hash equality do not identify the same distinct values."})
    if missing:
      issues.append({"code": "unmapped_non_null_hashes",
        "reason": f"{label}: {missing} non-null rows have no Consumer Key."})
    if unexpected or distinct_keys != distinct - missing_distinct:
      issues.append({"code": "consumer_key_lookup_invariant_failed",
        "reason": f"{label}: the generated Consumer Key projection is not a one-to-one mapping for the observed hashes."})
    if "dimension" in binding["roles"] and (nulls or duplicates):
      issues.append({"code": "dimension_key_not_unique_non_null",
        "reason": f"{label}: the candidate Dimension identity is not unique and non-null."})
  return {
    "inspection_status": "gaps_detected" if issues else "checked",
    "base_row_count": base_rows, "candidate_row_count": rows,
    "original_field_count": len(base_shape), "generated_field_count": len(fields),
    "original_projection_preserved": True,
    "row_count_preserved": rows == base_rows,
    "generated_datatypes": {name: "BIGINT" for name in fields},
  }, coverage, issues


def _inspect_candidate_relationship(*, conn, dialect, fact, dimension, fact_binding, dimension_binding):
  """Compare original and substituted relationship membership on the actual SELECTs.

  Existence checks prevent accidental multiplication by a duplicate Dimension row.
  Mapping coverage alone does not establish current Dimension membership.
  """
  keys = ("fact_rows", "null_hash_rows", "original_hash_orphan_rows", "missing_mapping_rows",
    "consumer_key_orphan_rows", "changed_membership_rows", "different_member_rows",
    "original_matched_rows", "consumer_matched_rows")
  if dialect.DIALECT_NAME == "mssql":
    counts = dialect.get_consumer_key_serving_inspector(conn).relationship_counts(
      fact=fact, dimension=dimension, fact_binding=fact_binding, dimension_binding=dimension_binding)
    return dict(zip(keys, counts, strict=True))
  q = dialect.quote_ident
  fh = f"f.{q(fact_binding['source_field']['column_name'])}"
  fk = f"f.{q(fact_binding['proposed_field'])}"
  dh = f"d.{q(dimension_binding['source_field']['column_name'])}"
  dk = f"d.{q(dimension_binding['proposed_field'])}"
  sql = f"""
    WITH fact_candidate AS (
      {fact["select"]}
    ), dimension_candidate AS (
      {dimension["select"]}
    ), matches AS (
      SELECT {fh} AS hash_value, {fk} AS consumer_value,
        EXISTS (SELECT 1 FROM dimension_candidate AS d WHERE {dh} = {fh}) AS hash_match,
        EXISTS (SELECT 1 FROM dimension_candidate AS d WHERE {dk} = {fk}) AS consumer_match,
        EXISTS (SELECT 1 FROM dimension_candidate AS d WHERE {dh} = {fh} AND {dk} = {fk}) AS same_member
      FROM fact_candidate AS f
    )
    SELECT count(*),
      count(*) FILTER (WHERE hash_value IS NULL),
      count(*) FILTER (WHERE hash_value IS NOT NULL AND NOT hash_match),
      count(*) FILTER (WHERE hash_value IS NOT NULL AND consumer_value IS NULL),
      count(*) FILTER (WHERE consumer_value IS NOT NULL AND NOT consumer_match),
      count(*) FILTER (WHERE hash_match <> consumer_match),
      count(*) FILTER (WHERE hash_match AND consumer_match AND NOT same_member),
      count(*) FILTER (WHERE hash_match),
      count(*) FILTER (WHERE consumer_match)
    FROM matches
  """
  return dict(zip(keys, map(int, conn.execute(sql).fetchone()), strict=True))


def _inspect_candidate_relationships(*, conn, dialect, preview, candidates, inspected_views):
  available = {view["dataset_name"]: view["candidate_row_count"] for view in inspected_views
    if view["inspection_status"] in {"checked", "gaps_detected"}}
  bindings = {(item["source_field"]["dataset_name"], item["proposed_field"]): item
    for item in preview["bindings"]}
  cache = {}
  rows = []
  issues = []
  incomplete = False
  for relationship in preview["relationships"]:
    entry = dict(relationship)
    if entry["state"] != "planned":
      rows.append(entry)
      continue
    fact = (entry["fact_dataset"], entry["fact_field"])
    dimension = (entry["dimension_dataset"], entry["dimension_field"])
    pair = (fact, dimension)
    label = f"{entry['model_name']} / {entry['relationship_name']}"
    if pair not in cache:
      if fact[0] not in available or dimension[0] not in available:
        cache[pair] = None
      else:
        try:
          cache[pair] = _inspect_candidate_relationship(conn=conn, dialect=dialect,
            fact=candidates[fact[0]], dimension=candidates[dimension[0]],
            fact_binding=bindings[fact], dimension_binding=bindings[dimension])
        except Exception:
          # Native errors can contain fragments of canonical SQL (and pepper).
          cache[pair] = None
    counts = cache[pair]
    entry["reference_coverage"] = counts
    if counts is None:
      incomplete = True
      entry["reference_status"] = "incomplete"
      issues.append({"code": "relationship_probe_failed",
        "reason": f"{label}: current relationship membership could not be verified."})
    elif counts["fact_rows"] != available[fact[0]]:
      incomplete = True
      entry["reference_status"] = "incomplete"
      issues.append({"code": "relationship_fact_row_count_changed",
        "reason": f"{label}: relationship inspection counted {counts['fact_rows']} Fact rows; "
          f"candidate inspection counted {available[fact[0]]}."})
    elif any(counts[key] for key in ("original_hash_orphan_rows", "missing_mapping_rows",
        "consumer_key_orphan_rows", "changed_membership_rows", "different_member_rows")):
      entry["reference_status"] = "gaps_detected"
      # A retained mapping may supply a valid integer for a formerly
      # published member. It cannot alone justify relationship substitution.
      issues.append({"code": "relationship_reference_gap",
        "reason": f"{label}: original orphan rows={counts['original_hash_orphan_rows']}, "
          f"missing mappings={counts['missing_mapping_rows']}, "
          f"Consumer Key orphan rows={counts['consumer_key_orphan_rows']}, "
          f"changed membership={counts['changed_membership_rows']}, "
          f"different member={counts['different_member_rows']}."})
    else:
      entry["reference_status"] = "checked"
    rows.append(entry)
  status = ("incomplete" if incomplete else "gaps_detected" if issues else
    "checked" if cache else "not_required")
  return rows, issues, status


@contextmanager
def _candidate_inspection_transaction(*, dialect, engine, target_system_short, profile_name, state_path,
    allocation, retained, retained_keys):
  if dialect.DIALECT_NAME != "mssql":
    with engine.consumer_key_allocation_transaction() as conn:
      yield conn
    return

  # Re-prove the same allocation evidence within the native inspection
  # transaction. The state lock precedes the database-scoped writer lock.
  context = resolve_architecture_artifact_context(profile_name=profile_name, target_system_short=target_system_short)
  binding = allocation["target_binding"]
  store = ConsumerKeyAllocationStateStore(
    state_path if state_path is not None else resolve_architecture_state_dir(context=context) / STATE_FILENAME,
    context_label=context.label, target_binding=binding)
  with store.locked(), engine.consumer_key_allocation_transaction(expected_target_binding=binding) as conn:
    state = store.load()
    native = dialect.get_consumer_key_allocator(conn)
    physical = build_consumer_key_physical_preview(dialect=dialect)
    if physical["status"] != "preview":
      raise ConsumerKeyServingPreviewError("Mapping demand changed during candidate inspection. Review again.")
    replay = _allocation_plan(physical=physical, context_label=context.label, target_binding=binding,
      initialize=False, state=state, allocator=native)
    if replay["status"] != "no_changes" or replay["fingerprint"] != allocation["fingerprint"]:
      raise ConsumerKeyServingPreviewError("Mapping allocation evidence changed during candidate inspection. Review again.")
    if retained_keys:
      physical = build_consumer_key_applied_physical_preview(dialect=dialect, mapping_keys=retained_keys)
      if physical["status"] != "preview":
        raise ConsumerKeyServingPreviewError("Retained mapping demand changed during candidate inspection. Review again.")
      replay = _allocation_plan(physical=physical, context_label=context.label, target_binding=binding,
        initialize=False, state=state, allocator=native)
      if replay["status"] != "no_changes" or replay["fingerprint"] != retained["fingerprint"]:
        raise ConsumerKeyServingPreviewError("Retained mapping evidence changed during candidate inspection. Review again.")
    yield conn


def inspect_duckdb_serving_candidates(**kwargs):
  return _inspect_native_serving_candidates(dialect_name="duckdb", allocate=allocate_duckdb_consumer_keys, **kwargs)


def inspect_mssql_serving_candidates(**kwargs):
  return _inspect_native_serving_candidates(dialect_name="mssql", allocate=allocate_mssql_consumer_keys, **kwargs)


def _inspect_native_serving_candidates(*, preview, candidates, dialect, engine,
    target_system_short, profile_name=None, state_path=None, architecture_state_store=None, dialect_name, allocate,
    report_timing=None):
  """Probe actual candidate SELECTs; never create or replace a view."""
  def timed(phase, started):
    # Optional operational diagnostics never enter deterministic review evidence.
    if report_timing is not None:
      report_timing(phase, perf_counter() - started)

  if preview["render_status"] != "rendered":
    return preview
  if dialect.DIALECT_NAME != dialect_name:
    raise ConsumerKeyServingPreviewError("Candidate coverage inspection requires the matching native dialect.")
  started = perf_counter()
  allocation = allocate(dialect=dialect, engine=engine,
    target_system_short=target_system_short, profile_name=profile_name, state_path=state_path)
  timed("Allocation preflight", started)
  body = {key: value for key, value in preview.items() if key != "fingerprint"}
  body["allocation_preflight_fingerprint"] = allocation["fingerprint"]
  if (allocation["status"] != "no_changes"
      or allocation["physical_plan_fingerprint"] != preview["physical_plan_fingerprint"]):
    body["coverage_status"] = "mapping_preflight_required"
    body["deployment_preflight"] = "blocked"
    body["issues"] = list(body["issues"]) + list(allocation.get("issues", ())) + [{
      "code": "mapping_preflight_required",
      "reason": "Verify or refresh the currently demanded mappings before inspecting candidate SELECTs."}]
    return _fingerprinted(body)

  retained_keys = preview.get("retained_mapping_keys", [])
  retained = None
  if retained_keys:
    started = perf_counter()
    retained = verify_applied_consumer_keys(dialect=dialect, engine=engine,
      target_system_short=target_system_short, profile_name=profile_name, state_path=state_path,
      mapping_keys=retained_keys)
    timed("Retained mapping preflight", started)
    body["retained_allocation_preflight_fingerprint"] = retained["fingerprint"]
    if retained["status"] != "no_changes":
      body["coverage_status"] = "mapping_preflight_required"
      body["deployment_preflight"] = "blocked"
      body["issues"] = list(body["issues"]) + list(retained.get("issues", ())) + [{
        "code": "retained_mapping_preflight_required",
        "reason": "Previously published mappings must still have verified allocation evidence before extending their views."}]
      return _fingerprinted(body)

  issues = []
  results = {}
  inspected_views = []
  # Like the allocation/coverage probes, this reads the existing target under
  # the native transaction boundary. It is not a deployment authorization.
  started = perf_counter()
  with _candidate_inspection_transaction(dialect=dialect, engine=engine, target_system_short=target_system_short,
      profile_name=profile_name, state_path=state_path, allocation=allocation, retained=retained, retained_keys=retained_keys) as conn:
    timed("Inspection transaction and evidence recheck", started)
    for view in preview["views"]:
      dataset_name = view["dataset_name"]
      row = dict(view)
      started = perf_counter()
      try:
        inspection, coverage, candidate_issues = _inspect_rendered_candidate(
          conn=conn, dialect=dialect, candidate=candidates[dataset_name])
        row.update(inspection)
        results.update({(dataset_name, name): value for name, value in coverage.items()})
        issues.extend(candidate_issues)
      except Exception as exc:
        # A native parser/binder exception can include a SQL fragment. Do not
        # put that fragment (or a resolved runtime pepper) in the JSON file.
        row["inspection_status"] = "incomplete"
        detail = (str(exc) if isinstance(exc, (ConsumerKeyServingPreviewError, NativeConsumerKeyServingError))
          else f"Candidate SELECT inspection failed ({type(exc).__name__}). Review the canonical Serving definition and applied upstream objects.")
        issues.append({"code": "candidate_probe_failed", "reason": f"{dataset_name}: {detail}"})
      inspected_views.append(row)
      timed(f"Candidate coverage: {dataset_name}", started)
    started = perf_counter()
    relationships, reference_issues, reference_status = _inspect_candidate_relationships(
      conn=conn, dialect=dialect, preview=preview, candidates=candidates, inspected_views=inspected_views)
    timed("Relationship coverage", started)
  body["views"] = inspected_views
  body["relationships"] = relationships
  body["relationship_coverage_status"] = reference_status
  body["bindings"] = [{**binding, "coverage": results.get(
    (binding["source_field"]["dataset_name"], binding["proposed_field"]))} for binding in preview["bindings"]]
  body["issues"] = list(body["issues"]) + issues + reference_issues
  body["coverage_status"] = ("incomplete" if any(item["code"] == "candidate_probe_failed" for item in issues)
    else "gaps_detected" if issues else "checked")
  body["target_context"] = allocation["target_context"]
  body["target_binding"] = allocation["target_binding"]
  architecture = body.get("architecture_preview")
  if architecture and architecture["status"] == "planned":
    started = perf_counter()
    try:
      context = resolve_architecture_artifact_context(
        profile_name=profile_name, target_system_short=target_system_short)
      recorded = (architecture_state_store or ArchitectureStateStore(context=context)).load()
      body["architecture_preview"] = inspect_recorded_serving_baseline(
        architecture_preview=architecture, recorded=recorded)
      if body["architecture_preview"]["recorded_baseline_status"] not in {"matched", "projected"}:
        body["issues"].append({"code": "serving_baseline_missing_or_stale",
          "reason": "The existing Serving contracts (including published Consumer Keys) must already be recorded as applied before new fields can be reviewed."})
    except Exception as exc:
      body["architecture_preview"] = {**architecture, "recorded_baseline_status": "unavailable"}
      body["issues"].append({"code": "serving_baseline_unavailable",
        "reason": f"Recorded Architecture State could not be verified ({type(exc).__name__})."})
    timed("Architecture State baseline", started)
  baseline_status = (body.get("architecture_preview") or {}).get("recorded_baseline_status")
  body["deployment_preflight"] = (("already_projected" if baseline_status == "projected" else "verified_for_review") if (
    body["coverage_status"] == "checked" and reference_status == "checked"
    and baseline_status in {"matched", "projected"}
    and not body["issues"]
  ) else "blocked")
  # This is a read-only preflight, not a publication receipt or authorization.
  return _fingerprinted(body)



def build_consumer_key_applied_serving_preview(*, dialect, state_store, context_label=None):
  """Resolve the target-specific operational Serving projection without writes.

  Unlike the prospective preview, this works from recorded Architecture State,
  independently of the global Semantic Layer setting. It does not claim
  physical availability, coverage or authority to execute DDL.
  """
  from metadata.architecture.consumer_key_serving import (
    read_applied_consumer_key_baseline,
    project_applied_consumer_key_state, resolve_applied_consumer_key_bindings,
  )
  from metadata.architecture.service import ArchitectureStateService
  recorded = read_applied_consumer_key_baseline(state_store)
  declared = ArchitectureStateService().build_declared_state()
  bindings = resolve_applied_consumer_key_bindings(declared=declared, recorded=recorded)
  operational = project_applied_consumer_key_state(
    declared=declared, recorded=recorded, bindings=bindings)
  resolved, locations = resolve_applied_serving_locations(dialect=dialect, bindings=bindings)
  payload = {
    "serving_plan_version": 1,
    "projection_source": "applied_architecture_state",
    "target_context": context_label,
    "status": "resolved" if bindings else ("no_published_fields" if recorded is not None else "no_recorded_state"),
    "coverage_status": "not_inspected",
    "warehouse_inspected": False,
    "serving_changed": False,
    "export_changed": False,
    "recorded_state_fingerprint": recorded.fingerprint if recorded else None,
    "operational_state_fingerprint": operational.fingerprint,
    "binding_count": len(resolved),
    "mapping_count": len(locations),
    "bindings": resolved,
    "datasets": [{
      "dataset_key": dataset_key,
      "generated_fields": [item["proposed_field"] for item in resolved
        if f"serving.{item['source_field']['dataset_name']}" == dataset_key],
    } for dataset_key in sorted({f"serving.{item['source_field']['dataset_name']}" for item in resolved})],
  }
  return _fingerprinted(payload)



def resolve_applied_serving_locations(*, dialect, bindings):
  """Add physical locations from precisely the applied namespace set."""
  from metadata.architecture.consumer_key_serving import ConsumerKeyServingContractError
  from metadata.services.consumer_key_physical import build_consumer_key_applied_physical_preview
  if not bindings:
    return [], {}
  if dialect.DIALECT_NAME not in {"duckdb", "mssql"}:
    raise ConsumerKeyServingContractError("Published Consumer Key projections currently require managed DuckDB or SQL Server views.")
  physical = build_consumer_key_applied_physical_preview(
    dialect=dialect, mapping_keys={item["mapping_key"] for item in bindings})
  if physical["status"] != "preview":
    raise ConsumerKeyServingContractError("The published Consumer Key mapping contract cannot be resolved.")
  locations = {item["mapping_key"]: item for item in physical["mappings"]}
  resolved = []
  for binding in bindings:
    location = locations[binding["mapping_key"]]
    resolved.append({**binding, "owner": location["owner"]["dataset_name"],
      "join": "left", "mapping_schema": location["schema_name"],
      "mapping_table": location["table_name"], "hash_contract_fingerprint": location["hash_contract_fingerprint"]})
  return resolved, locations


def resolve_applied_serving_dataset(*, dataset, dialect, state_store):
  """Single dataset contract and render bindings from one recorded baseline."""
  from metadata.architecture.consumer_key_serving import (
    read_applied_consumer_key_baseline, scoped_applied_consumer_key_state,
    resolve_applied_consumer_key_bindings, project_applied_consumer_key_state,
  )
  from metadata.architecture.service import ArchitectureStateService
  from metadata.architecture.state import ArchitectureState

  state = ArchitectureStateService().build_declared_dataset_state(dataset)
  declared = ArchitectureState(datasets=(state,))
  recorded = scoped_applied_consumer_key_state(
    read_applied_consumer_key_baseline(state_store), state.dataset_key)
  bindings = resolve_applied_consumer_key_bindings(declared=declared, recorded=recorded)
  operational = project_applied_consumer_key_state(
    declared=declared, recorded=recorded, bindings=bindings).datasets[0]
  resolved, _ = resolve_applied_serving_locations(dialect=dialect, bindings=bindings)
  return operational, resolved
