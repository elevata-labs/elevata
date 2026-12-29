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

from dataclasses import asdict, dataclass, replace
from collections import defaultdict

from django.conf import settings
from django.core.exceptions import ValidationError
from django.db import transaction

from metadata.generation.hashing import RUNTIME_PEPPER_TOKEN, build_surrogate_expression
from metadata.models import ConsumerKeyMapping, SemanticLayer, SemanticRelationship, TargetColumn
from metadata.promotion.canonical import canonical_sha256, canonicalize_metadata_value
from metadata.promotion.snapshot_builder import MetadataIdentityResolver
from metadata.rendering.dsl import parse_surrogate_dsl
from metadata.rendering.expr import FuncCall
from metadata.services.key_adoption import trace_adopted_surrogate_key
from metadata.services.semantic_relationships import validate_semantic_relationship


PLAN_VERSION = 2


def review_applied_identity_contracts(plan, *, current, recorded):
  """Require loaded owner and proven hash-origin contracts to be applied."""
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


@dataclass(frozen=True)
class FieldReference:
  dataset_key: str
  column_key: str
  layer: str
  dataset_name: str
  column_name: str
  datatype: str
  max_length: int | None
  nullable: bool
  has_stable_lineage: bool


@dataclass(frozen=True)
class DimensionBinding:
  dimension_key: str
  dimension_name: str
  field: FieldReference


@dataclass(frozen=True)
class RelationshipDecision:
  model_key: str
  model_name: str
  relationship_key: str
  relationship_name: str
  dimension_key: str
  dimension_name: str
  state: str
  code: str
  reason: str
  fact_field: FieldReference | None = None
  dimension_field: FieldReference | None = None
  owner_column_key: str | None = None


@dataclass(frozen=True)
class MappingDemand:
  owner: FieldReference
  hash_origin: FieldReference
  hash_contract_fingerprint: str
  dimension_bindings: tuple[DimensionBinding, ...]
  fact_fields: tuple[FieldReference, ...]
  relationship_keys: tuple[str, ...]
  mapping_key: str | None = None
  mapping_state: str = "unregistered"


@dataclass(frozen=True)
class RetainedMapping:
  mapping_key: str
  owner: FieldReference | None
  state: str


@dataclass(frozen=True)
class ConsumerKeyPlan:
  configured_enabled: bool
  mappings: tuple[MappingDemand, ...] = ()
  relationships: tuple[RelationshipDecision, ...] = ()
  retained_mappings: tuple[RetainedMapping, ...] = ()

  @property
  def status(self):
    if not self.configured_enabled:
      return "disabled"
    if any(item.state == "blocked" for item in self.relationships):
      return "blocked"
    return "planned" if self.mappings else "no_demand"

  def to_payload(self):
    body = {
      "plan_version": PLAN_VERSION,
      "configured_enabled": self.configured_enabled,
      "status": self.status,
      "mapping_count": len(self.mappings),
      "registered_mapping_count": sum(item.mapping_state == "registered" for item in self.mappings),
      "unregistered_mapping_count": sum(item.mapping_state == "unregistered" for item in self.mappings),
      "retired_demand_count": sum(item.mapping_state == "retired" for item in self.mappings),
      "retained_mapping_count": len(self.retained_mappings),
      "planned_relationship_count": sum(r.state == "planned" for r in self.relationships),
      "unchanged_relationship_count": sum(r.state == "unchanged" for r in self.relationships),
      "blocked_relationship_count": sum(r.state == "blocked" for r in self.relationships),
      "mappings": [asdict(item) for item in self.mappings],
      "retained_mappings": [asdict(item) for item in self.retained_mappings],
      "relationships": [asdict(item) for item in self.relationships],
    }
    return canonicalize_metadata_value({**body, "fingerprint": canonical_sha256(body)})


def _ref(column, resolver):
  dataset = column.target_dataset
  return FieldReference(
    dataset_key=resolver.object_key_for(dataset),
    column_key=resolver.object_key_for(column),
    layer=dataset.target_schema.short_name,
    dataset_name=dataset.target_dataset_name,
    column_name=column.target_column_name,
    datatype=column.datatype,
    max_length=column.max_length,
    nullable=column.nullable,
    # The existing transport identity has a name-based fallback for curated
    # objects. This is diagnostic evidence, not permission to name a physical
    # mapping table from an identity that can change on rename.
    has_stable_lineage=bool(dataset.lineage_key and column.lineage_key),
  )


def _hex_hash_shape(column):
  return column.datatype == "STRING" and column.max_length == 64


def _generated_hash_fingerprint(column):
  """Recognize the explicitly system-generated SHA-256 identity contract.

  The expression is parsed with an inert placeholder for the runtime binding;
  neither the runtime pepper nor the actual hash values enter the plan.
  """
  dataset = column.target_dataset
  layer = dataset.target_schema.short_name
  expression = (column.surrogate_expression or "").strip()
  if (layer not in {"rawcore", "bizcore"} or dataset.is_hist or not dataset.active
      or not column.active or column.nullable or not _hex_hash_shape(column)
      or column.system_role != "surrogate_key" or not column.is_system_managed
      or column.lineage_origin != "surrogate_key" or column.portable_expression is not None
      or dataset.target_columns.filter(active=True, system_role="surrogate_key").count() != 1
      or RUNTIME_PEPPER_TOKEN not in expression):
    return None
  if layer == "bizcore":
    # Reuse the canonical generated-SK contract check without involving the
    # business key in mapping ownership, allocation, or matching.
    bks = list(dataset.target_columns.filter(active=True, system_role="business_key")
      .values_list("target_column_name", flat=True))
    schema = dataset.target_schema
    if not bks or expression != build_surrogate_expression(
        natural_key_cols=bks, pepper="", null_token=schema.surrogate_key_null_token,
        pair_sep=schema.surrogate_key_pair_separator, comp_sep=schema.surrogate_key_component_separator):
      return None
  try:
    parsed = parse_surrogate_dsl(expression.replace(RUNTIME_PEPPER_TOKEN, "'planning-placeholder'"))
  except (ValueError, TypeError):
    return None
  if not isinstance(parsed, FuncCall) or parsed.name.upper() != "HASH256" or len(parsed.args) != 1:
    return None
  return canonical_sha256({"algorithm": "SHA-256", "representation": "hex64", "expression": expression})


def _qualified_identity(serving_column):
  """Find the immediate Bizcore owner and prove its generated hash origin."""
  owner = trace_adopted_surrogate_key(serving_column)
  if owner is None or owner.target_dataset.target_schema.short_name != "bizcore":
    return None, "The declared Serving Surrogate Key must directly preserve the single Bizcore Surrogate Key."
  return _qualified_owner_identity(owner)


def _qualified_owner_identity(owner):
  """Re-prove a registered Bizcore identity independently of semantic demand."""
  if (owner.target_dataset.target_schema.short_name != "bizcore"
      or owner.system_role != "surrogate_key" or not owner.active
      or not owner.target_dataset.active or owner.target_dataset.is_hist):
    return None, "The registered Bizcore Surrogate Key is no longer active."
  current = owner
  visited = set()
  while current.pk not in visited:
    visited.add(current.pk)
    if not _hex_hash_shape(current) or current.nullable:
      break
    if current.is_system_managed:
      fingerprint = _generated_hash_fingerprint(current)
      if fingerprint is not None:
        return (owner, current, fingerprint), ""
      break
    if current.target_dataset.target_schema.short_name != "bizcore":
      break
    current = trace_adopted_surrogate_key(current)
    if current is None:
      break
  return None, "The Bizcore Surrogate Key has no proven unchanged, system-generated SHA-256 origin."


def _decision(role, state, code, reason, **fields):
  return RelationshipDecision(
    model_key=str(role.semantic_model.logical_key),
    model_name=role.semantic_model.name,
    relationship_key=str(role.logical_key),
    relationship_name=role.analytical_name,
    dimension_key=str(role.dimension.logical_key),
    dimension_name=role.dimension.name,
    state=state, code=code, reason=reason, **fields,
  )


def _retained_mappings(registrations, demanded_owner_ids, resolver):
  return tuple(
    RetainedMapping(
      mapping_key=str(item.logical_key),
      owner=_ref(item.owner_column, resolver) if item.owner_column_id else None,
      state=("detached" if item.owner_column_id is None else
             "retired" if not item.active else "not_required"),
    )
    for item in registrations if item.owner_column_id not in demanded_owner_ids
  )


@transaction.atomic
def build_consumer_key_plan():
  """Read the configured, active Semantic Relationship demand; do not write.

  Plans are portable diagnostics. They do not prove physical uniqueness,
  reference coverage, materialization readiness, or approved deployment.
  No table name is generated here. Owner refresh may consume a scoped physical
  preview of this demand; this planner itself never performs allocation.
  """
  resolver = MetadataIdentityResolver()
  registrations = list(ConsumerKeyMapping.objects.select_related(
    "owner_column__target_dataset__target_schema").order_by("logical_key"))
  registered_by_owner = {item.owner_column_id: item for item in registrations if item.owner_column_id}
  if not SemanticLayer.current().use_consumer_keys:
    return ConsumerKeyPlan(False, retained_mappings=_retained_mappings(registrations, set(), resolver))

  roles = SemanticRelationship.objects.filter(semantic_model__active=True).select_related(
    "semantic_model__fact_dataset__target_schema", "semantic_model__domain",
    "dimension__source_dataset__target_schema",
  ).order_by("logical_key")
  decisions = []
  grouped = defaultdict(list)
  proofs = {}
  dimension_keys = {}
  reference_claims = defaultdict(set)
  owner_ids = {}

  def reference(column):
    ref = _ref(column, resolver)
    reference_claims[ref.dataset_key].add(column.target_dataset_id)
    reference_claims[ref.column_key].add(column.pk)
    return ref

  for role in roles:
    dimension = role.dimension
    if dimension.pk not in dimension_keys:
      dimension_keys[dimension.pk] = list(
        component.target_column for component in dimension.key_components.select_related(
          "target_column__target_dataset__target_schema").order_by("target_column_id")
      )
    keys = dimension_keys[dimension.pk]
    if not keys:
      decisions.append(_decision(role, "blocked", "dimension_key_missing",
        "Define the Semantic Dimension key before planning Consumer Keys."))
      continue
    candidates = [key for key in keys if key.system_role == "surrogate_key"
                  and (_hex_hash_shape(key) or key.datatype == "BINARY")]
    if not candidates:
      decisions.append(_decision(role, "unchanged", "no_hash_surrogate_key",
        "The declared Dimension key is not a candidate SHA-256 Surrogate Key."))
      continue
    if len(keys) != 1 or len(candidates) != 1:
      decisions.append(_decision(role, "blocked", "composite_hash_key",
        "Consumer Keys require the complete single-column Dimension Surrogate Key."))
      continue
    target = candidates[0]
    target_ref = reference(target)
    if not _hex_hash_shape(target):
      decisions.append(_decision(role, "blocked", "unsupported_hash_representation",
        "Generated elevata SHA-256 keys use STRING(64) hexadecimal representation.",
        dimension_field=target_ref))
      continue
    if role.cardinality != "n_to_1":
      decisions.append(_decision(role, "blocked", "unsupported_cardinality",
        "Consumer Key planning requires a many-to-one Semantic Relationship.",
        dimension_field=target_ref))
      continue
    components = list(role.components.select_related(
      "source_column__target_dataset__target_schema", "target_column"))
    validation = validate_semantic_relationship(role)
    if (not validation.valid or len(components) != 1
        or components[0].target_column_id != target.pk or target.target_dataset_id != dimension.source_dataset_id):
      decisions.append(_decision(role, "blocked", "invalid_relationship",
        "Repair the complete, active Fact-to-Dimension key mapping before planning Consumer Keys.",
        dimension_field=target_ref))
      continue
    source = components[0].source_column
    source_ref = reference(source)
    fields = {"fact_field": source_ref, "dimension_field": target_ref}
    if role.semantic_model.domain_id and not role.semantic_model.domain.active:
      decisions.append(_decision(role, "blocked", "inactive_domain",
        "The active Semantic Model belongs to an inactive Domain.", **fields))
      continue
    if not _hex_hash_shape(source):
      decisions.append(_decision(role, "blocked", "incompatible_fact_key",
        "The declared Fact Relationship key must use the matching STRING(64) hash contract.", **fields))
      continue
    if target.pk not in proofs:
      proofs[target.pk] = _qualified_identity(target)
    proof, reason = proofs[target.pk]
    if proof is None:
      decisions.append(_decision(role, "blocked", "unproven_hash_identity", reason, **fields))
      continue
    owner, origin, fingerprint = proof
    owner_ref = reference(owner)
    owner_ids[owner_ref.column_key] = owner.pk
    origin_ref = reference(origin)
    decision = _decision(role, "planned", "qualified_hash_identity",
      "A declared Serving key preserves a proven Bizcore SHA-256 Surrogate Key.",
      owner_column_key=owner_ref.column_key, **fields)
    decisions.append(decision)
    grouped[owner_ref.column_key].append((owner_ref, origin_ref, fingerprint, decision))

  # A malformed metadata graph can claim the same portable lineage for
  # different physical objects. Do not silently coalesce those identities.
  ambiguous = {key for key, claims in reference_claims.items() if len(claims) > 1}
  if ambiguous:
    rejected = set()
    for owner_key, entries in list(grouped.items()):
      kept = []
      for owner, origin, fingerprint, decision in entries:
        refs = (owner, origin, decision.fact_field, decision.dimension_field)
        if any(ref.dataset_key in ambiguous or ref.column_key in ambiguous for ref in refs):
          rejected.add(decision.relationship_key)
        else:
          kept.append((owner, origin, fingerprint, decision))
      if kept:
        grouped[owner_key] = kept
      else:
        del grouped[owner_key]
    decisions = [
      replace(item, state="blocked", code="ambiguous_portable_identity",
        reason="Multiple metadata objects claim the same portable identity. Repair lineage before allocation.",
        owner_column_key=None)
      if item.relationship_key in rejected else item
      for item in decisions
    ]

  demands = []
  demanded_owner_ids = set()
  for owner_key, entries in sorted(grouped.items()):
    owner, origin, fingerprint, _ = entries[0]
    # Several Semantic Models/Roles may use one dimension identity and even
    # the same fact column. Deduplicate only within that owner, never across
    # different identities. Physical output naming is a later concern.
    dimensions = {}
    fact_fields = {}
    relationship_keys = []
    for _, _, _, decision in entries:
      dimensions[decision.dimension_key] = DimensionBinding(
        decision.dimension_key, decision.dimension_name, decision.dimension_field)
      fact_fields[decision.fact_field.column_key] = decision.fact_field
      relationship_keys.append(decision.relationship_key)
    owner_id = owner_ids[owner_key]
    demanded_owner_ids.add(owner_id)
    registration = registered_by_owner.get(owner_id)
    demands.append(MappingDemand(
      owner=owner, hash_origin=origin, hash_contract_fingerprint=fingerprint,
      mapping_key=str(registration.logical_key) if registration else None,
      mapping_state=("registered" if registration.active else "retired") if registration else "unregistered",
      dimension_bindings=tuple(dimensions[key] for key in sorted(dimensions)),
      fact_fields=tuple(fact_fields[key] for key in sorted(fact_fields)),
      relationship_keys=tuple(sorted(relationship_keys)),
    ))
  return ConsumerKeyPlan(True, tuple(demands), tuple(decisions),
    _retained_mappings(registrations, demanded_owner_ids, resolver))


def _demand_definition(plan):
  """Compare planning evidence without registration-only changes."""
  return (plan.configured_enabled, plan.relationships, tuple(
    replace(item, mapping_key=None, mapping_state="unregistered") for item in plan.mappings
  ))


@transaction.atomic
def register_consumer_key_mappings(*, expected_fingerprint):
  """Register only reviewed mapping identities in the authoring metadata.

  This is an explicit intermediate development operation, not approval of a
  warehouse deployment. No physical mapping or consumer value is created.
  Future Architecture Control integration must call this at its authoring
  boundary before packaging/promoting the approved architecture.
  """
  if getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") != "authoring":
    raise ValidationError("Consumer Key Mapping identities must be registered in the authoring environment.")
  # Serializes concurrent registration requests (the global row is seeded by
  # migration). Non-cooperating metadata edits are not a consistent snapshot
  # guarantee, so re-check demand before and after registration.
  configuration = SemanticLayer.objects.select_for_update().filter(scope=SemanticLayer.GLOBAL_SCOPE).first()
  if not configuration or not configuration.use_consumer_keys:
    raise ValidationError("Enable Consumer Keys before registering mappings.")
  reviewed = build_consumer_key_plan()
  if reviewed.to_payload()["fingerprint"] != expected_fingerprint:
    raise ValidationError("The Consumer Key plan has changed. Review the current plan first.")
  if reviewed.status == "blocked":
    raise ValidationError("Repair blocked Consumer Key relationships before registering any mappings.")
  resolver = MetadataIdentityResolver()
  owners = []
  for demand in reviewed.mappings:
    try:
      owner = TargetColumn.objects.select_for_update().get(
        target_dataset__target_schema__short_name="bizcore",
        target_dataset__target_dataset_name=demand.owner.dataset_name,
        target_column_name=demand.owner.column_name,
      )
    except (TargetColumn.DoesNotExist, TargetColumn.MultipleObjectsReturned):
      raise ValidationError("A reviewed Consumer Key owner no longer resolves uniquely.")
    if resolver.object_key_for(owner) != demand.owner.column_key:
      raise ValidationError("A reviewed Consumer Key owner has changed.")
    owners.append(owner)
  if build_consumer_key_plan().to_payload()["fingerprint"] != expected_fingerprint:
    raise ValidationError("The Consumer Key plan changed during registration. Review it again.")
  for owner in owners:
    registration, created = ConsumerKeyMapping.objects.select_for_update().get_or_create(owner_column=owner)
    if not created and not registration.active:
      registration.active = True
      registration.save()
  result = build_consumer_key_plan()
  if (_demand_definition(result) != _demand_definition(reviewed)
      or any(item.mapping_state != "registered" for item in result.mappings)):
    raise ValidationError("Consumer Key demand changed during registration. No registration was committed.")
  return result
