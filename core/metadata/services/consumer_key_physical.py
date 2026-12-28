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
import os
import re
from uuid import UUID

from django.db import transaction

from metadata.models import ConsumerKeyMapping, TargetSchema
from metadata.promotion.canonical import canonical_sha256, canonicalize_metadata_value
from metadata.services.consumer_key_planning import (
  FieldReference, MappingDemand, ConsumerKeyPlan, build_consumer_key_plan,
  _qualified_owner_identity, _ref,
)
from metadata.promotion.snapshot_builder import MetadataIdentityResolver
from metadata.architecture.consumer_key_serving import published_mapping_keys


PHYSICAL_PLAN_VERSION = 1
DEFAULT_KEYMAP_SCHEMA = "keymap"
HASH_KEY_COLUMN = "hash_key"
CONSUMER_KEY_COLUMN = "consumer_key"
MAX_CONSUMER_KEY = 9_223_372_036_854_775_807


@dataclass(frozen=True)
class MappingColumn:
  name: str
  datatype: str
  max_length: int | None = None
  nullable: bool = False


MAPPING_COLUMNS = (
  MappingColumn(HASH_KEY_COLUMN, "STRING", 64),
  MappingColumn(CONSUMER_KEY_COLUMN, "BIGINT"),
)

# Physical constraints alone do not prove these invariants. Even a backend
# with native PRIMARY KEY / UNIQUE / CHECK needs a controlled writer and
# matching source/consumer equality semantics.
REQUIRED_INVARIANTS = (
  "full_sha256_hex64_unchanged",
  "hash_key_not_null",
  "consumer_key_not_null",
  "hash_key_unique",
  "consumer_key_unique",
  "consumer_key_positive",
  "consumer_key_signed_bigint_range",
  "allocate_new_values_above_existing_max",
  "never_reassign_or_recycle",
  "single_writer_or_equivalent_atomicity",
  "no_allocation_for_null_fact_keys",
  "non_null_relationship_reference_coverage",
  "verify_existing_object_contract_and_identity",
  "missing_previously_allocated_mapping_requires_recovery",
)


@dataclass(frozen=True)
class PhysicalMappingContract:
  mapping_key: str
  schema_name: str
  table_name: str
  owner: FieldReference
  owner_schema_name: str
  hash_contract_fingerprint: str
  columns: tuple[MappingColumn, ...] = MAPPING_COLUMNS

  @property
  def logical_name(self):
    return f"{self.schema_name}.{self.table_name}"

  def to_payload(self):
    return {
      **asdict(self),
      "logical_name": self.logical_name,
      "allocation_start": 1,
      "allocation_max": str(MAX_CONSUMER_KEY),
      "required_invariants": REQUIRED_INVARIANTS,
      "retention": "append_only_no_automatic_drop_or_truncate",
      "namespace_change": "controlled_relocation_required",
      "missing_previously_allocated_mapping": "block_recovery_required",
    }


@dataclass(frozen=True)
class MappingDDLPreview:
  contract: PhysicalMappingContract
  physical_columns: tuple[dict[str, object], ...]
  table_creation_ddl: str
  native_constraints_previewed: tuple[str, ...]

  def to_payload(self):
    return {
      **self.contract.to_payload(),
      "physical_columns": self.physical_columns,
      "table_creation_ddl": self.table_creation_ddl,
      "native_constraints_previewed": self.native_constraints_previewed,
      "constraint_strategy": ("native_constraints_plus_runtime_validation"
                              if self.native_constraints_previewed
                              else "runtime_validation_required"),
    }


def mapping_table_name(mapping_key: str | UUID) -> str:
  """Stable physical name from the complete registered UUID, never a field name."""
  return "ck_" + UUID(str(mapping_key)).hex


def _schema_issue(schema_name, reserved_schema_names, dialect):
  # Follow the existing elevata Short Name convention and reject namespace
  # collisions even on a backend which treats identifier case insensitively.
  if not re.fullmatch(r"[a-z][a-z0-9]{0,9}", schema_name or ""):
    return "keymap_schema_name_invalid", "The keymap schema must start with a lowercase letter, contain only lowercase letters/digits, and be at most 10 characters."
  if schema_name.casefold() in {str(name).casefold() for name in reserved_schema_names if name}:
    return "keymap_schema_collision", "The keymap schema must be separate from metadata logging and all declared warehouse layers."
  if dialect.should_quote(schema_name):
    return "keymap_schema_reserved", "Choose a non-reserved keymap schema identifier for this dialect."
  return None


def _preview_mapping(demand, *, schema_name, owner_schema_name, dialect):
  if not demand.mapping_key or demand.mapping_state != "registered":
    raise ValueError("A physical mapping must have a registered Logical Key.")
  if (demand.owner.layer != "bizcore" or demand.owner.datatype != "STRING"
      or demand.owner.max_length != 64 or demand.owner.nullable):
    raise ValueError("The mapping owner must be a non-null qualified Bizcore SHA-256 field.")
  contract = PhysicalMappingContract(
    mapping_key=str(UUID(str(demand.mapping_key))),
    schema_name=schema_name,
    table_name=mapping_table_name(demand.mapping_key),
    owner=demand.owner,
    owner_schema_name=owner_schema_name,
    hash_contract_fingerprint=demand.hash_contract_fingerprint,
  )
  physical_columns = tuple({
    "name": column.name,
    "type": dialect.map_logical_type(datatype=column.datatype, max_length=column.max_length, strict=True),
    "nullable": column.nullable,
  } for column in contract.columns)
  ddl, constraints = dialect.render_consumer_key_mapping_table_preview(
    schema=schema_name, table=contract.table_name, columns=list(physical_columns))
  return MappingDDLPreview(contract, physical_columns, ddl, tuple(constraints))


def build_physical_preview(semantic_plan, *, dialect, schema_name, owner_schema_name, reserved_schema_names):
  """Pure, portable-to-dialect contract preview, deliberately not an execution plan."""
  payload = {
    "physical_plan_version": PHYSICAL_PLAN_VERSION,
    "semantic_plan_fingerprint": semantic_plan.to_payload()["fingerprint"],
    "dialect": dialect.DIALECT_NAME,
    "configured_enabled": semantic_plan.configured_enabled,
    "schema_name": schema_name,
    "status": "preview",
    "issues": [],
    "schema_creation_ddl": None,
    "mapping_count": 0,
    "retained_mapping_count": len(semantic_plan.retained_mappings),
    "mappings": [],
    "preview_only": True,
    "execution_ready": False,
    "warehouse_inspected": False,
  }

  def issue(code, message, *, status="blocked"):
    payload["status"] = status
    payload["issues"].append({"code": code, "reason": message})

  if semantic_plan.status == "disabled":
    payload["status"] = "disabled"
  elif semantic_plan.status == "no_demand":
    payload["status"] = "no_demand"
  elif semantic_plan.status == "blocked":
    issue("semantic_plan_blocked", "Resolve the blocked semantic relationships before planning any physical mapping.")
  elif any(item.mapping_state != "registered" or not item.mapping_key for item in semantic_plan.mappings):
    issue("mapping_registration_required", "Register all reviewed mapping identities before planning their physical objects.",
      status="registration_required")
  elif not owner_schema_name:
    issue("bizcore_schema_missing", "The physical Bizcore schema must be declared in architecture metadata.")
  else:
    # Validate only for active demand: an unused feature never provisions a schema.
    problem = _schema_issue(schema_name, (*reserved_schema_names, owner_schema_name), dialect)
    if problem:
      issue(*problem)
    else:
      try:
        previews = [_preview_mapping(demand, schema_name=schema_name,
          owner_schema_name=owner_schema_name, dialect=dialect) for demand in semantic_plan.mappings]
        if len({item.contract.table_name for item in previews}) != len(previews):
          raise ValueError("More than one demanded mapping resolves to the same physical table.")
        payload["schema_creation_ddl"] = dialect.render_create_schema_if_not_exists(schema_name)
        payload["mappings"] = [item.to_payload() for item in sorted(previews, key=lambda x: x.contract.table_name)]
        payload["mapping_count"] = len(previews)
      except (ValueError, NotImplementedError, TypeError) as exc:
        # Never return a partially deployable preview.
        payload["schema_creation_ddl"] = None
        payload["mappings"] = []
        payload["mapping_count"] = 0
        issue("physical_contract_invalid", str(exc))
  return canonicalize_metadata_value({**payload, "fingerprint": canonical_sha256(payload)})


def _preview_local_plan(semantic_plan, *, dialect, schema_name=None):
  schema_name = os.getenv("ELEVATA_KEYMAP_SCHEMA_NAME", DEFAULT_KEYMAP_SCHEMA) if schema_name is None else schema_name
  schemas = list(TargetSchema.objects.values_list("short_name", "schema_name"))
  owner_schema_name = next((name for layer, name in schemas if layer == "bizcore"), None)
  reserved_names = [name for pair in schemas for name in pair]
  reserved_names.append(os.getenv("ELEVATA_META_SCHEMA_NAME", "meta"))
  return build_physical_preview(semantic_plan, dialect=dialect, schema_name=schema_name,
    owner_schema_name=owner_schema_name, reserved_schema_names=reserved_names)


@transaction.atomic
def build_consumer_key_physical_preview(*, dialect, schema_name=None):
  """Resolve only local architecture metadata and dialect renderers; no warehouse I/O."""
  return _preview_local_plan(build_consumer_key_plan(), dialect=dialect, schema_name=schema_name)


@transaction.atomic
def build_consumer_key_owner_physical_preview(*, dialect, owner_dataset_id, recorded=None):
  """Maintain the union of active semantic and applied published demand.

  Previously published fields are an operational obligation on this target,
  even when a new export no longer requests Consumer Keys. This never grants
  authority to initialize a mapping during an ordinary owner load.
  """
  published = published_mapping_keys(recorded)
  registrations = list(ConsumerKeyMapping.objects.filter(
    owner_column__target_dataset_id=owner_dataset_id,
    owner_column__target_dataset__target_schema__short_name="bizcore",
  ).select_related("owner_column__target_dataset__target_schema").order_by("logical_key"))
  keys = {str(item.logical_key) for item in registrations}
  if not keys:
    return None

  semantic_plan = build_consumer_key_plan()
  mappings = {item.mapping_key: item for item in semantic_plan.mappings
    if item.mapping_key in keys and item.mapping_state == "registered"}
  required = keys & published
  resolver = MetadataIdentityResolver()
  for registration in registrations:
    key = str(registration.logical_key)
    if key not in required or key in mappings:
      continue
    proof, reason = _qualified_owner_identity(registration.owner_column)
    if proof is None:
      raise ValueError(f"Published Consumer Key mapping {key}: {reason}")
    owner, origin, fingerprint = proof
    mappings[key] = MappingDemand(
      owner=_ref(owner, resolver), hash_origin=_ref(origin, resolver),
      hash_contract_fingerprint=fingerprint, dimension_bindings=(), fact_fields=(),
      relationship_keys=(), mapping_key=key, mapping_state="registered",
    )
  if not mappings:
    return None

  relationship_keys = {key for item in mappings.values() for key in item.relationship_keys}
  # This is an operational plan, not a change to the portable global setting.
  # An unrelated unregistered or blocked relationship cannot expand this scope.
  scoped = ConsumerKeyPlan(True, mappings=tuple(mappings[key] for key in sorted(mappings)),
    relationships=tuple(item for item in semantic_plan.relationships
      if item.relationship_key in relationship_keys))
  physical = _preview_local_plan(scoped, dialect=dialect)
  body = {key: value for key, value in physical.items() if key != "fingerprint"}
  body.update(configured_enabled=semantic_plan.configured_enabled,
    published_mapping_keys=sorted(required))
  return canonicalize_metadata_value({**body, "fingerprint": canonical_sha256(body)})


@transaction.atomic
def build_consumer_key_applied_physical_preview(*, dialect, mapping_keys):
  """Re-prove only the exact registered namespaces needed by applied fields.

  No semantic demand is consulted. In particular a disabled switch, newly
  added relationships and retained mappings with no published fields cannot
  change this set. This is a metadata preview, not allocation evidence.
  """
  keys = frozenset(mapping_keys)
  registrations = list(ConsumerKeyMapping.objects.filter(
    logical_key__in=keys,
  ).select_related("owner_column__target_dataset__target_schema").order_by("logical_key"))
  if {str(item.logical_key) for item in registrations} != keys:
    raise ValueError("A published Consumer Key mapping registration is missing.")
  resolver = MetadataIdentityResolver()
  mappings = []
  for registration in registrations:
    owner = registration.owner_column
    if owner is None:
      raise ValueError("A published Consumer Key mapping registration is detached.")
    proof, reason = _qualified_owner_identity(owner)
    if proof is None:
      raise ValueError(f"Published Consumer Key mapping {registration.logical_key}: {reason}")
    owner, origin, fingerprint = proof
    mappings.append(MappingDemand(
      owner=_ref(owner, resolver), hash_origin=_ref(origin, resolver),
      hash_contract_fingerprint=fingerprint, dimension_bindings=(), fact_fields=(),
      relationship_keys=(), mapping_key=str(registration.logical_key), mapping_state="registered",
    ))
  return _preview_local_plan(ConsumerKeyPlan(True, mappings=tuple(mappings)), dialect=dialect)
