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

"""Derived Serving columns in the existing Architecture State vocabulary.

This module defines the portable desired projection. Only controlled
Serving publication advances its applied physical contract.
"""

from collections import defaultdict
from dataclasses import asdict, replace
from uuid import UUID

from .diff import diff_architecture_states
from .migration_planner import MigrationPlanner
from .state import ColumnState
from metadata.promotion.canonical import canonical_sha256


CONSUMER_KEY_ROLE = "consumer_key"


class ConsumerKeyServingContractError(ValueError):
  """The proposed generated Serving column contract does not resolve."""


def proposed_field_name(*, mapping_key, column_key):
  return "ck_" + canonical_sha256({"mapping_key": mapping_key, "column_key": column_key})[:32]


def qualified_consumer_key_state_bindings():
  """Derive portable field identities, independently of target/dialect."""
  from metadata.models import SemanticLayer
  from metadata.services.consumer_key_planning import build_consumer_key_plan
  if not SemanticLayer.current().use_consumer_keys:
    return []
  plan = build_consumer_key_plan().to_payload()
  if plan["status"] != "planned" or any(
    item["mapping_state"] != "registered" for item in plan["mappings"]
  ):
    return []
  bindings = {}
  for mapping in plan["mappings"]:
    key = mapping["mapping_key"]
    for field in [item["field"] for item in mapping["dimension_bindings"]] + list(mapping["fact_fields"]):
      bindings[(key, field["column_key"])] = {
        "mapping_key": key, "source_field": field, "datatype": "BIGINT",
        "proposed_field": proposed_field_name(mapping_key=key, column_key=field["column_key"]),
      }
  return sorted(bindings.values(), key=lambda item: (
    item["source_field"]["dataset_name"].casefold(),
    item["source_field"]["column_name"].casefold(), item["mapping_key"]))


def projection_signature(dataset):
  return tuple(col.fingerprint for col in dataset.column_states
    if col.is_system_managed and col.system_role == CONSUMER_KEY_ROLE) if dataset else ()



def published_mapping_keys(recorded):
  """Identify operational demand in the applied state, not desired metadata.

  New publications store the alias preimage; its integrity is checked against
  the already fingerprinted generated column name. Older publications can be
  resolved by reproducing that exact name from registered mapping identities
  and portable Serving field identities. Never guess on a missing or ambiguous
  match, and never write metadata or the applied state here.
  """
  if recorded is None:
    return frozenset()
  projected = [
    (ds, col) for ds in recorded.datasets
    for col in ds.column_states
    if col.system_role == CONSUMER_KEY_ROLE
  ]
  if not projected:
    return frozenset()

  from metadata.models import ConsumerKeyMapping, TargetColumn
  from metadata.promotion.snapshot_builder import MetadataIdentityResolver

  keys = set()
  legacy = defaultdict(set)
  for ds, col in projected:
    if (ds.schema_short_name != "serving" or ds.materialization_type not in (None, "view")
        or not col.is_system_managed or not col.active or col.datatype != "BIGINT"):
      raise ConsumerKeyServingContractError("Recorded Consumer Key field contract is invalid.")
    mapping_key = col.consumer_key_mapping_key
    source_key = col.consumer_key_source_column_key
    if mapping_key is None and source_key is None:
      legacy[ds.dataset_name].add(col.column_name)
      continue
    if (not isinstance(mapping_key, str) or not mapping_key
        or not isinstance(source_key, str) or not source_key
        or proposed_field_name(mapping_key=mapping_key, column_key=source_key) != col.column_name):
      raise ConsumerKeyServingContractError("Recorded Consumer Key binding does not match its published field.")
    try:
      if str(UUID(mapping_key)) != mapping_key:
        raise ValueError("Noncanonical mapping UUID.")
    except ValueError as exc:
      raise ConsumerKeyServingContractError("Recorded Consumer Key mapping identity is invalid.") from exc
    keys.add(mapping_key)

  if legacy:
    registrations = list(ConsumerKeyMapping.objects.values_list("logical_key", flat=True))
    candidates = [str(key) for key in registrations]
    resolver = MetadataIdentityResolver()
    matches = defaultdict(list)
    # Legacy recovery is metadata-only and limited to applied projected views.
    # Current source type is not authority to change an already published view.
    fields = TargetColumn.objects.filter(
      target_dataset__target_schema__short_name="serving",
      target_dataset__target_dataset_name__in=tuple(legacy),
    ).select_related("target_dataset__target_schema")
    for field in fields:
      ds_name = field.target_dataset.target_dataset_name
      field_key = resolver.object_key_for(field)
      for key in candidates:
        alias = proposed_field_name(mapping_key=key, column_key=field_key)
        if alias in legacy[ds_name]:
          matches[(ds_name, alias)].append(key)
    for ds_name, aliases in legacy.items():
      for alias in aliases:
        found = matches[(ds_name, alias)]
        if len(found) != 1:
          raise ConsumerKeyServingContractError(
            f"{ds_name}: published Consumer Key binding cannot be uniquely resolved. "
            "Controlled publication reconciliation is required.")
        keys.add(found[0])

  # An applied field may outlive active semantic demand, but must never
  # implicitly transfer its identity to another owner or resurrect a detached
  # mapping. A retired registration with an attached owner is still a physical
  # obligation until controlled retirement of the projection.
  try:
    registrations = {
      str(key): owner_id for key, owner_id in ConsumerKeyMapping.objects.filter(
        logical_key__in=keys).values_list("logical_key", "owner_column_id")
    }
  except (ValueError, TypeError) as exc:
    raise ConsumerKeyServingContractError("Recorded Consumer Key mapping identity is invalid.") from exc
  if set(registrations) != keys or any(owner is None for owner in registrations.values()):
    raise ConsumerKeyServingContractError(
      "A published Consumer Key mapping is missing or detached. Controlled reconciliation is required.")
  return frozenset(keys)



def read_applied_consumer_key_baseline(state_store):
  """Fail closed on uncertain publication and unreadable existing state."""
  if publication_pending_path(state_store).exists():
    raise ConsumerKeyServingContractError("Consumer Key Serving publication requires recovery before loading.")
  recorded = state_store.load()
  if recorded is None and state_store.state_file_path().exists():
    raise ConsumerKeyServingContractError("Recorded Architecture State is unreadable.")
  return recorded


def scoped_applied_consumer_key_state(recorded, dataset_key):
  if recorded is None:
    return None
  dataset = recorded.datasets_by_key.get(dataset_key)
  return replace(recorded, datasets=(dataset,) if dataset is not None else ())


def resolve_applied_consumer_key_bindings(*, declared, recorded):
  """Reconstruct exactly the target's published bindings from applied evidence.

  The current semantic switch and relationship catalogue are not authority
  for replacing an existing warehouse view. Resolve the published preimages
  against current active Serving fields; older states use exact alias recovery.
  No physical verification or permission to write a view is implied.
  """
  keys = published_mapping_keys(recorded)
  if not keys:
    return []
  from metadata.models import TargetColumn
  from metadata.promotion.snapshot_builder import MetadataIdentityResolver
  from metadata.services.consumer_key_planning import _ref

  projected = {
    ds.dataset_key: (ds, [col for col in ds.column_states if col.system_role == CONSUMER_KEY_ROLE])
    for ds in recorded.datasets if projection_signature(ds)
  }
  names = [ds.dataset_name for ds, _ in projected.values()]
  fields = TargetColumn.objects.filter(
    active=True, target_dataset__active=True,
    target_dataset__target_schema__short_name="serving",
    target_dataset__target_dataset_name__in=names,
  ).select_related("target_dataset__target_schema")
  resolver = MetadataIdentityResolver()
  by_dataset = defaultdict(list)
  for source in fields:
    by_dataset[f"serving.{source.target_dataset.target_dataset_name}"].append(
      (source, resolver.object_key_for(source)))
  bindings = []
  for dataset_key, (applied, columns) in sorted(projected.items()):
    current = declared.datasets_by_key.get(dataset_key)
    if current is None or current.materialization_type not in (None, "view"):
      raise ConsumerKeyServingContractError(
        f"{dataset_key}: the published Serving view no longer resolves. Controlled reconciliation is required.")
    previous_fields = {col.column_name: col for col in applied.column_states
      if col.system_role != CONSUMER_KEY_ROLE}
    current_fields = {col.column_name: col for col in current.column_states}
    names = {name.casefold() for name in current_fields}
    for generated in columns:
      mapping_key = generated.consumer_key_mapping_key
      source_key = generated.consumer_key_source_column_key
      candidate_keys = (mapping_key,) if mapping_key is not None else sorted(keys)
      matches = [(key, source, field_key)
        for source, field_key in by_dataset[dataset_key]
        if source_key is None or field_key == source_key
        for key in candidate_keys
        if proposed_field_name(mapping_key=key, column_key=field_key) == generated.column_name]
      if len(matches) != 1 or generated.column_name.casefold() in names:
        raise ConsumerKeyServingContractError(
          f"{dataset_key}: a published Consumer Key field cannot be uniquely reconstructed.")
      key, source, field_key = matches[0]
      previous = previous_fields.get(source.target_column_name)
      now = current_fields.get(source.target_column_name)
      if (previous is None or now is None or previous.fingerprint != now.fingerprint
          or previous.lineage_key != now.lineage_key
          or not now.active or now.datatype != "STRING" or now.max_length != 64):
        raise ConsumerKeyServingContractError(
          f"{dataset_key}.{source.target_column_name}: the published hash source contract changed. "
          "Controlled reconciliation is required.")
      names.add(generated.column_name.casefold())
      bindings.append({
        "mapping_key": key, "source_field": asdict(_ref(source, resolver)),
        "datatype": "BIGINT", "proposed_field": generated.column_name,
      })
  return bindings


def project_applied_consumer_key_state(*, declared, recorded, bindings):
  """Build the operational projection without adding or retiring fields.

  Reuse the same generated-column construction as publication, but require
  exact agreement with every applied signature (including column order).
  """
  state = project_consumer_key_serving_state(state=declared, bindings=bindings)
  require_matching_published_projection(
    current=state, recorded=recorded,
    dataset_keys=set(state.datasets_by_key) | (set(recorded.datasets_by_key) if recorded else set()),
  )
  return state


def require_matching_published_projection(*, current, recorded, dataset_keys):
  wanted = current.datasets_by_key
  applied = recorded.datasets_by_key if recorded is not None else {}
  for key in sorted(dataset_keys):
    if projection_signature(wanted.get(key)) != projection_signature(applied.get(key)):
      raise ConsumerKeyServingContractError(
        f"{key}: Consumer Key Serving projection differs from its applied contract. "
        "Review Consumer Key Provisioning before executing this scope.")


def publication_pending_path(state_store):
  return state_store.state_file_path().with_name("consumer_key_serving_publication_pending.json")


def project_consumer_key_serving_state(*, state, bindings):
  """Return a new state with precisely the prospective generated fields.

  No TargetColumn rows are introduced. Re-projecting replaces only this
  reserved, system-managed state role; all declared columns remain intact.
  The caller must supply a qualified binding plan, never treat a blocked or
  incomplete demand plan as authorization to retire fields.
  """
  by_dataset = defaultdict(list)
  for binding in bindings:
    field = binding["source_field"]
    if field["layer"] != "serving" or binding["datatype"] != "BIGINT":
      raise ConsumerKeyServingContractError("Only Serving BIGINT bindings may be projected.")
    by_dataset[f"serving.{field['dataset_name']}"].append(binding)
  if set(by_dataset) - set(state.datasets_by_key):
    raise ConsumerKeyServingContractError("A demanded Serving dataset is missing from Architecture State.")

  projected = []
  for dataset in state.datasets:
    if dataset.schema_short_name != "serving":
      projected.append(dataset)
      continue
    base = tuple(col for col in dataset.column_states
      if not (col.is_system_managed and col.system_role == CONSUMER_KEY_ROLE))
    names = {col.column_name.casefold() for col in base}
    active = {col.column_name for col in base if col.active}
    generated = []
    for binding in by_dataset.get(dataset.dataset_key, ()):
      field = binding["source_field"]
      name = binding["proposed_field"]
      if name != proposed_field_name(mapping_key=binding["mapping_key"], column_key=field["column_key"]):
        raise ConsumerKeyServingContractError("Consumer Key field does not match its binding identity.")
      if field["column_name"] not in active:
        raise ConsumerKeyServingContractError(f"{dataset.dataset_key}: source field is missing or inactive.")
      if name.casefold() in names:
        raise ConsumerKeyServingContractError(f"{dataset.dataset_key}: generated field name collision.")
      names.add(name.casefold())
      generated.append(ColumnState(
        column_name=name, datatype="BIGINT", nullable=True, active=True,
        is_system_managed=True, system_role=CONSUMER_KEY_ROLE,
        consumer_key_mapping_key=binding["mapping_key"],
        consumer_key_source_column_key=field["column_key"],
      ))
    projected.append(replace(dataset, column_states=base + tuple(generated)))
  return replace(state, datasets=tuple(projected))


def preview_consumer_key_serving_architecture(*, state, bindings, operational=None):
  """Use the ordinary diff and migration planner, without applying the plan.

  Target-aware reviews compare the actual additive delta against the applied
  operational projection. They retain unrelated views in the comparison and
  still provide baseline evidence for every demanded view, including those
  requiring no DDL. The candidate fingerprint is scoped to the passed bindings.
  """
  projected = project_consumer_key_serving_state(state=state, bindings=bindings)
  scope = {f"serving.{b['source_field']['dataset_name']}" for b in bindings}
  previous = operational if operational is not None else state
  next_state = (replace(previous, datasets=tuple(
    projected.datasets_by_key[ds.dataset_key] if ds.dataset_key in scope else ds
    for ds in previous.datasets)) if operational is not None else projected)
  diff = diff_architecture_states(previous=previous, current=next_state)
  keys = {item.dataset_key for item in diff.column_changes}
  if operational is not None and any(item.change_type != "COLUMN_ADDED" for item in diff.column_changes):
    raise ConsumerKeyServingContractError("Additive publication must not change or remove an applied field.")
  plan = MigrationPlanner().plan(diff, relevant_dataset_keys=keys, architecture_state=next_state,
    expand_related_hist=False)
  if diff.dataset_changes or (operational is not None and keys - scope) or any(
    action.action_type != "REBUILD_DATASET" or action.strategy != "CREATE_OR_REPLACE_VIEW"
    or action.dataset_key not in keys for action in plan.actions
  ) or {action.dataset_key for action in plan.actions} != keys:
    raise ConsumerKeyServingContractError("Generated Serving fields require only managed view replacement actions.")
  return {
    "status": "planned",
    "declared_state_fingerprint": state.fingerprint,
    "projected_state_fingerprint": projected.fingerprint,
    "affected_dataset_count": len(keys),
    "column_changes": [asdict(item) for item in diff.column_changes],
    "migration_actions": [asdict(item) for item in plan.actions],
    "datasets": [{
      "dataset_key": key,
      "declared_fingerprint": state.datasets_by_key[key].fingerprint,
      "projected_fingerprint": projected.datasets_by_key[key].fingerprint,
      **({"applied_fingerprint": previous.datasets_by_key[key].fingerprint} if operational is not None else {}),
    } for key in sorted(scope if operational is not None else keys)],
    "recorded_baseline_status": "not_inspected",
    "recorded_state_changed": False,
  }


def inspect_recorded_serving_baseline(*, architecture_preview, recorded):
  """Check only the affected applied contracts; no reconciliation or adoption."""
  result = dict(architecture_preview)
  rows = []
  for row in architecture_preview["datasets"]:
    observed = recorded.datasets_by_key.get(row["dataset_key"]) if recorded is not None else None
    status = ("missing" if observed is None else
      "projected" if observed.fingerprint == row["projected_fingerprint"] else
      "matched" if observed.fingerprint == row.get("applied_fingerprint", row["declared_fingerprint"]) else "stale")
    rows.append({**row, "recorded_status": status,
      "recorded_fingerprint": observed.fingerprint if observed is not None else None})
  result["datasets"] = rows
  # A mixed batch can contain previously verified views and new deltas.
  unchanged_review = architecture_preview.get("reviewed_recorded_state_fingerprint", recorded.fingerprint if recorded else None) == (
    recorded.fingerprint if recorded else None)
  result["recorded_baseline_status"] = (
    "missing_or_stale" if not unchanged_review else
    "projected" if rows and all(row["recorded_status"] == "projected" for row in rows) else
    "matched" if all(row["recorded_status"] in {"matched", "projected"} for row in rows)
    else "missing_or_stale")
  result["recorded_state_fingerprint"] = recorded.fingerprint if recorded is not None else None
  return result


def has_published_consumer_key_fields(recorded):
  """Navigation hint only; no binding, physical or execution claims."""
  return bool(recorded and any(col.system_role == CONSUMER_KEY_ROLE
    for ds in recorded.datasets for col in ds.column_states))


def consumer_key_provisioning_needs_review():
  """Expose the review link after disabling, without resolving secrets or opening a warehouse."""
  from metadata.config.targets import resolve_target_system_name
  from metadata.architecture.paths import resolve_architecture_artifact_context
  from metadata.architecture.store import ArchitectureStateStore
  try:
    context = resolve_architecture_artifact_context(target_system_short=resolve_target_system_name())
    store = ArchitectureStateStore(context=context)
    recorded = store.load()
    return (publication_pending_path(store).exists() or has_published_consumer_key_fields(recorded)
      or (recorded is None and store.state_file_path().exists()))
  except Exception:
    # The optional navigation hint must not block unrelated catalog/control.
    return False
