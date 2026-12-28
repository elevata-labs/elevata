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

import json

import pytest
from django.core.exceptions import ValidationError
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import connection
from django.test import override_settings
from django.test.utils import CaptureQueriesContext

from metadata.generation.hashing import build_surrogate_expression
from metadata.models import (
  ConsumerKeyMapping, DatasetGrain, DatasetGrainComponent, SemanticLayer, SemanticModel,
  TargetColumn, TargetColumnInput, TargetDataset, TargetDatasetInput, TargetSchema,
)
from metadata.services.consumer_key_planning import build_consumer_key_plan, register_consumer_key_mappings
from metadata.services.key_adoption import adopt_dataset_keys, suggest_dataset_keys
from metadata.services.semantic_dimensions import initialize_semantic_dimension
from metadata.services.semantic_relationships import create_semantic_relationship


def dataset(layer, name):
  return TargetDataset.objects.create(
    target_schema=TargetSchema.objects.get(short_name=layer), target_dataset_name=name,
  )


def column(ds, name, datatype="STRING", max_length=64, **kwargs):
  return TargetColumn.objects.create(
    target_dataset=ds, target_column_name=name, datatype=datatype,
    max_length=max_length, nullable=False, **kwargs,
  )


def direct_key(source, layer, dataset_name, column_name):
  ds = dataset(layer, dataset_name)
  TargetDatasetInput.objects.create(target_dataset=ds, upstream_target_dataset=source.target_dataset, role="primary")
  key = column(ds, column_name)
  TargetColumnInput.objects.create(target_column=key, upstream_target_column=source)
  proposal = suggest_dataset_keys(ds)
  adopt_dataset_keys(ds.pk, selection="surrogate_key", expected_signature=proposal.signature)
  key.refresh_from_db()
  return key


def dimension_for(key, name):
  return initialize_semantic_dimension(
    name=name, source_dataset=key.target_dataset,
    key_column_ids=[key.pk], attribute_column_ids=[],
  )


def relate(model, dimension, source, target, role=""):
  return create_semantic_relationship(
    semantic_model=model, dimension=dimension, role=role, cardinality="n_to_1",
    column_pairs=[(source.pk, target.pk)],
  )


def configured(enabled=True):
  SemanticLayer.objects.update_or_create(scope="global", defaults={"use_consumer_keys": enabled})


@pytest.fixture
def graph(db):
  configured()
  rawcore = dataset("rawcore", "rc_company")
  column(rawcore, "company_no", system_role="business_key", is_system_managed=True)
  schema = rawcore.target_schema
  root = column(rawcore, "hash_identity", system_role="surrogate_key", is_system_managed=True,
    lineage_origin="surrogate_key",
    surrogate_expression=build_surrogate_expression(
      ["company_no"], pepper="", null_token=schema.surrogate_key_null_token,
      pair_sep=schema.surrogate_key_pair_separator, comp_sep=schema.surrogate_key_component_separator,
    ))
  owner = direct_key(root, "bizcore", "bc_company", "company_identity")
  serving = direct_key(owner, "serving", "sv_company", "member")
  dimension = dimension_for(serving, "Company")
  fact = dataset("serving", "sv_sales")
  fk = column(fact, "employer")
  grain = DatasetGrain.objects.create(target_dataset=fact, status="confirmed")
  DatasetGrainComponent.objects.create(grain=grain, target_column=fk)
  model = SemanticModel.objects.create(name="Sales Model", fact_dataset=fact)
  role = relate(model, dimension, fk, serving)
  return root, owner, serving, dimension, fact, fk, model, role


def test_disabled_setting_has_no_demands(graph):
  configured(False)
  plan = build_consumer_key_plan()
  assert plan.status == "disabled"
  assert not plan.mappings and not plan.relationships


def test_plans_only_declared_hash_identity_and_is_read_only(graph):
  root, owner, serving, dimension, fact, fk, model, role = graph
  with CaptureQueriesContext(connection) as queries:
    plan = build_consumer_key_plan()
  assert not any(q["sql"].lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP"))
                 for q in queries.captured_queries)
  assert plan.status == "planned"
  assert len(plan.mappings) == 1
  demand = plan.mappings[0]
  assert demand.owner.dataset_name == owner.target_dataset.target_dataset_name
  assert demand.owner.column_name == owner.target_column_name
  assert demand.hash_origin.dataset_name == root.target_dataset.target_dataset_name
  assert demand.dimension_bindings[0].field.column_name == serving.target_column_name
  assert demand.fact_fields[0].column_name == fk.target_column_name
  assert demand.relationship_keys == (str(role.logical_key),)
  assert plan.relationships[0].state == "planned"
  assert plan.to_payload() == build_consumer_key_plan().to_payload()
  assert len(plan.to_payload()["fingerprint"]) == 64
  assert not demand.owner.has_stable_lineage
  assert "runtime:pepper" not in json.dumps(plan.to_payload())


def test_multiple_models_roles_and_serving_dimensions_share_owner(graph):
  root, owner, serving, dimension, fact, fk, model, role = graph
  other = SemanticModel.objects.create(name="Other Sales", fact_dataset=fact)
  relate(other, dimension, fk, serving, role="Buyer")
  second_fk = column(fact, "seller")
  relate(other, dimension, second_fk, serving, role="Seller")
  alternate = direct_key(owner, "serving", "sv_company_alternate", "alternative_member")
  alternate_dim = dimension_for(alternate, "Company Alternate")
  relate(other, alternate_dim, fk, alternate)
  plan = build_consumer_key_plan()
  assert plan.status == "planned"
  assert len(plan.mappings) == 1
  demand = plan.mappings[0]
  assert len(demand.dimension_bindings) == 2
  assert len(demand.relationship_keys) == 4
  assert {field.column_name for field in demand.fact_fields} == {"employer", "seller"}


def test_different_bizcore_owners_are_not_conflated_by_shared_rawcore_origin(graph):
  root, owner, serving, dimension, fact, fk, model, role = graph
  second_owner = direct_key(root, "bizcore", "bc_secondary_company", "secondary_identity")
  alternate = direct_key(second_owner, "serving", "sv_secondary_company", "member")
  dim = dimension_for(alternate, "Secondary Company")
  relate(model, dim, fk, alternate)
  plan = build_consumer_key_plan()
  assert len(plan.mappings) == 2
  assert len({d.owner.column_key for d in plan.mappings}) == 2
  assert len({d.hash_origin.column_key for d in plan.mappings}) == 1
  assert len({d.fact_fields[0].column_key for d in plan.mappings}) == 1


def test_unused_dimensions_and_inactive_models_do_not_allocate(graph):
  root, owner, serving, dimension, fact, fk, model, role = graph
  unused = direct_key(owner, "serving", "sv_unused_company", "member")
  dim = dimension_for(unused, "Unused Company")
  retired = SemanticModel.objects.create(name="Retired Sales", fact_dataset=fact, active=False)
  relate(retired, dim, fk, unused)
  plan = build_consumer_key_plan()
  assert len(plan.relationships) == 1
  assert len(plan.mappings[0].dimension_bindings) == 1
  model.active = False
  model.save()
  assert build_consumer_key_plan().status == "no_demand"


@pytest.mark.parametrize("datatype, key_role, dataset_name, dimension_name, key_name", [
  ("INTEGER", "surrogate_key", "sv_native_integer", "Native Integer Dimension", "integer_key"),
  ("DATE", "business_key", "sv_calendar", "Calendar", "calendar_date"),
])
def test_native_non_hash_relationship_is_left_unchanged(
    graph, datatype, key_role, dataset_name, dimension_name, key_name):
  _, _, _, _, fact, _, model, _ = graph
  ds = dataset("serving", dataset_name)
  key = column(ds, key_name, datatype=datatype, max_length=None, system_role=key_role)
  fk = column(fact, f"fact_{key_name}", datatype=datatype, max_length=None)
  role = relate(model, dimension_for(key, dimension_name), fk, key)
  plan = build_consumer_key_plan()
  decision = next(item for item in plan.relationships if item.relationship_key == str(role.logical_key))
  assert decision.state == "unchanged"
  assert decision.code == "no_hash_surrogate_key"
  assert len(plan.mappings) == 1


def test_unmarked_dimension_key_does_not_infer_hash_from_name_or_width(graph):
  _, _, serving, _, _, _, _, _ = graph
  TargetColumn.objects.filter(pk=serving.pk).update(system_role="")
  plan = build_consumer_key_plan()
  assert plan.status == "no_demand"
  assert plan.relationships[0].code == "no_hash_surrogate_key"


@pytest.mark.parametrize("change", ["origin", "lineage", "fact_shape"])
def test_unproven_candidate_fails_closed(graph, change):
  root, _, serving, _, _, fk, _, _ = graph
  if change == "origin":
    TargetColumn.objects.filter(pk=root.pk).update(surrogate_expression="CONCAT('x', 'y')")
  elif change == "lineage":
    TargetColumnInput.objects.filter(target_column=serving).update(active=False)
  else:
    TargetColumn.objects.filter(pk=fk.pk).update(max_length=32)
  plan = build_consumer_key_plan()
  assert plan.status == "blocked"
  assert not plan.mappings
  assert plan.relationships[0].code == (
    "incompatible_fact_key" if change == "fact_shape" else "unproven_hash_identity")


def test_generated_bizcore_key_can_own_demand(graph):
  from metadata.services.bizcore_surrogate_keys import generate_bizcore_surrogate_key

  root, _, _, _, fact, fk, model, _ = graph
  rawcore = root.target_dataset
  bk = rawcore.target_columns.get(system_role="business_key")
  ds = dataset("bizcore", "bc_generated_company")
  TargetDatasetInput.objects.create(target_dataset=ds, upstream_target_dataset=rawcore, role="primary")
  dst = column(ds, "company_no", system_role="business_key")
  TargetColumnInput.objects.create(target_column=dst, upstream_target_column=bk)
  generated = generate_bizcore_surrogate_key(ds.pk)
  serving = direct_key(generated, "serving", "sv_generated_company", "member")
  dim = dimension_for(serving, "Generated Company")
  relate(model, dim, fk, serving)
  plan = build_consumer_key_plan()
  assert plan.status == "planned"
  demand = next(item for item in plan.mappings if item.owner.dataset_name == ds.target_dataset_name)
  assert demand.owner.column_key == demand.hash_origin.column_key


def test_command_exports_new_diagnostic_file_only(graph, tmp_path):
  path = tmp_path / "consumer_key_plan.json"
  call_command("elevata_consumer_key", "plan", "--output", str(path))
  saved = json.loads(path.read_text(encoding="utf-8"))
  assert saved == build_consumer_key_plan().to_payload()
  with pytest.raises(CommandError):
    call_command("elevata_consumer_key", "plan", "--output", str(path))
  assert json.loads(path.read_text(encoding="utf-8")) == saved



def register_current():
  return register_consumer_key_mappings(expected_fingerprint=build_consumer_key_plan().to_payload()["fingerprint"])


def test_registration_is_explicit_and_idempotent(graph):
  plan = build_consumer_key_plan()
  assert not ConsumerKeyMapping.objects.exists()
  assert plan.mappings[0].mapping_state == "unregistered"
  assert plan.mappings[0].mapping_key is None
  registered = register_current()
  assert registered.status == "planned"
  key = registered.mappings[0].mapping_key
  assert key == str(ConsumerKeyMapping.objects.get().logical_key)
  assert registered.mappings[0].mapping_state == "registered"
  assert register_current().to_payload() == registered.to_payload()
  assert ConsumerKeyMapping.objects.count() == 1
  with pytest.raises(ValidationError, match="plan has changed"):
    register_consumer_key_mappings(expected_fingerprint=plan.to_payload()["fingerprint"])


def test_switch_off_and_back_keeps_mapping_identity(graph):
  mapping_key = register_current().mappings[0].mapping_key
  configured(False)
  disabled = build_consumer_key_plan()
  assert disabled.status == "disabled"
  assert not disabled.mappings
  assert disabled.retained_mappings[0].mapping_key == mapping_key
  assert disabled.retained_mappings[0].state == "not_required"
  with pytest.raises(ValidationError, match="Enable Consumer Keys"):
    register_current()
  configured()
  assert build_consumer_key_plan().mappings[0].mapping_key == mapping_key
  assert ConsumerKeyMapping.objects.count() == 1


def test_mapping_identity_survives_owner_rename(graph):
  _, owner, _, _, _, _, _, _ = graph
  mapping_key = register_current().mappings[0].mapping_key
  before = build_consumer_key_plan()
  # Curated dataset/column names can change; their metadata rows are preserved.
  TargetDataset.objects.filter(pk=owner.target_dataset_id).update(target_dataset_name="bc_company_renamed")
  TargetColumn.objects.filter(pk=owner.pk).update(target_column_name="renamed_identity")
  after = build_consumer_key_plan()
  assert after.status == "planned"
  assert after.mappings[0].owner.column_name == "renamed_identity"
  assert after.mappings[0].owner.dataset_name == "bc_company_renamed"
  assert after.mappings[0].mapping_key == mapping_key
  assert after.to_payload()["fingerprint"] != before.to_payload()["fingerprint"]
  assert ConsumerKeyMapping.objects.count() == 1


def test_repoint_to_non_hash_never_uses_stale_mapping(graph):
  _, owner, serving, _, _, _, _, _ = graph
  mapping_key = register_current().mappings[0].mapping_key
  ordinary = column(owner.target_dataset, "ordinary_identifier")
  TargetColumnInput.objects.filter(target_column=serving).update(upstream_target_column=ordinary)
  # A still-declared hash-shaped Surrogate Key with invalidated lineage
  # must fail closed instead of silently consuming the previous mapping.
  blocked = build_consumer_key_plan()
  assert blocked.status == "blocked"
  assert blocked.relationships[0].code == "unproven_hash_identity"
  assert not blocked.mappings
  assert blocked.retained_mappings[0].mapping_key == mapping_key
  with pytest.raises(ValidationError, match="Repair blocked"):
    register_current()
  # After explicit authoring correction, a non-hash key is simply unchanged.
  TargetColumn.objects.filter(pk=serving.pk).update(system_role="business_key")
  unchanged = build_consumer_key_plan()
  assert unchanged.status == "no_demand"
  assert unchanged.relationships[0].state == "unchanged"
  assert unchanged.retained_mappings[0].mapping_key == mapping_key
  assert ConsumerKeyMapping.objects.count() == 1


def test_repoint_to_another_hash_owner_gets_a_different_mapping(graph):
  root, owner, serving, _, _, _, _, _ = graph
  original_key = register_current().mappings[0].mapping_key
  other = direct_key(root, "bizcore", "bc_new_owner", "new_identity")
  TargetDatasetInput.objects.filter(target_dataset=serving.target_dataset).update(
    upstream_target_dataset=other.target_dataset)
  TargetColumnInput.objects.filter(target_column=serving).update(upstream_target_column=other)
  changed = build_consumer_key_plan()
  assert changed.status == "planned"
  assert changed.mappings[0].mapping_key is None
  assert changed.retained_mappings[0].mapping_key == original_key
  result = register_current()
  assert result.mappings[0].mapping_key != original_key
  assert ConsumerKeyMapping.objects.count() == 2
  # Removing an old owner detaches, rather than recycles, its mapping.
  owner.delete()
  old = ConsumerKeyMapping.objects.get(logical_key=original_key)
  assert old.owner_column_id is None
  assert build_consumer_key_plan().retained_mappings[0].state == "detached"
  old.owner_column = other
  with pytest.raises(ValidationError, match="cannot be assigned"):
    old.save()


def test_registration_refuses_stale_plan_and_promotion_target(graph):
  fingerprint = build_consumer_key_plan().to_payload()["fingerprint"]
  with override_settings(ELEVATA_RUNTIME_MODE="promotion_target"):
    with pytest.raises(ValidationError, match="authoring environment"):
      register_consumer_key_mappings(expected_fingerprint=fingerprint)
  assert not ConsumerKeyMapping.objects.exists()
  with pytest.raises(ValidationError, match="plan has changed"):
    register_consumer_key_mappings(expected_fingerprint="stale")
  assert not ConsumerKeyMapping.objects.exists()


def test_registered_mapping_identity_is_portable(graph):
  from metadata.promotion.snapshot_builder import build_environment_metadata_snapshot
  plan = register_current()
  snapshot = build_environment_metadata_snapshot(environment_label="dev")
  rows = [item for item in snapshot.metadata.objects if item.model_name == "ConsumerKeyMapping"]
  assert len(rows) == 1
  assert rows[0].fields["logical_key"] == plan.mappings[0].mapping_key
  assert rows[0].fields["owner_column"] == plan.mappings[0].owner.column_key
  assert rows[0].fields["active"] is True


def test_register_command_requires_reviewed_fingerprint(graph):
  with pytest.raises(CommandError, match="plan has changed"):
    call_command("elevata_consumer_key", "register", "--expected-fingerprint", "stale")
  fingerprint = build_consumer_key_plan().to_payload()["fingerprint"]
  call_command("elevata_consumer_key", "register", "--expected-fingerprint", fingerprint)
  assert ConsumerKeyMapping.objects.count() == 1



def test_retired_mapping_can_be_explicitly_reactivated_without_a_new_key(graph):
  mapping_key = register_current().mappings[0].mapping_key
  mapping = ConsumerKeyMapping.objects.get(logical_key=mapping_key)
  mapping.active = False
  mapping.save()
  assert mapping.retired_at is not None
  plan = build_consumer_key_plan()
  assert plan.mappings[0].mapping_state == "retired"
  assert plan.mappings[0].mapping_key == mapping_key
  reactivated = register_current()
  assert reactivated.mappings[0].mapping_key == mapping_key
  assert reactivated.mappings[0].mapping_state == "registered"
  mapping.refresh_from_db()
  assert mapping.active and mapping.retired_at is None
  assert ConsumerKeyMapping.objects.count() == 1
