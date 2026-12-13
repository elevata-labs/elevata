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

import pytest
from django.core.exceptions import ValidationError
from django.urls import reverse

from metadata.models import (SemanticDimension, SemanticHierarchy, SemanticModel,
  TargetColumn, TargetColumnInput, TargetDataset, TargetDatasetInput, TargetSchema)
from metadata.services.semantic_dimensions import initialize_semantic_dimension, set_dimension_key
from metadata.services.semantic_hierarchies import add_hierarchy_level, set_hierarchy_level_keys
from metadata.services.semantic_relationships import create_semantic_relationship, validate_semantic_relationship
from metadata.services.semantic_validation import validate_semantic_dimension

pytestmark = pytest.mark.django_db


@pytest.fixture
def semantic_fields():
  schema = TargetSchema.objects.get(short_name="serving")
  ds = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Nullability Dimension")
  key = TargetColumn.objects.create(target_dataset=ds, target_column_name="Key", datatype="INTEGER", nullable=False)
  detail = TargetColumn.objects.create(target_dataset=ds, target_column_name="Description", datatype="STRING", nullable=True)
  return ds, key, detail


def test_semantic_authoring_rejects_nullable_keys_and_accepts_descriptive_fields(semantic_fields):
  ds, key, detail = semantic_fields
  with pytest.raises(ValidationError, match="Dimension key.*NOT NULL"):
    initialize_semantic_dimension(name="Test", source_dataset=ds, key_column_ids=[key.pk, detail.pk], attribute_column_ids=[])
  assert not SemanticDimension.objects.filter(source_dataset=ds).exists()
  dim = initialize_semantic_dimension(name="Test", source_dataset=ds, key_column_ids=[key.pk],
    attribute_column_ids=[detail.pk], label_column_id=detail.pk)
  with pytest.raises(ValidationError, match="Dimension key.*NOT NULL"):
    set_dimension_key(dim, key_column_ids=[detail.pk])
  assert dim.key_components.get().target_column_id == key.pk
  hierarchy = SemanticHierarchy.objects.create(dimension=dim, name="Test")
  with pytest.raises(ValidationError, match="Hierarchy level key.*NOT NULL"):
    add_hierarchy_level(hierarchy, name="Description", key_column_ids=[detail.pk])
  assert not hierarchy.levels.exists()
  level = add_hierarchy_level(hierarchy, name="Key", key_column_ids=[key.pk], label_column_id=detail.pk)
  with pytest.raises(ValidationError, match="Hierarchy level key.*NOT NULL"):
    set_hierarchy_level_keys(level, column_ids=[detail.pk])
  assert level.key_components.get().target_column_id == key.pk
  assert validate_semantic_dimension(dim).valid


def test_serving_key_protection_applies_to_form_and_grid_toggle(client, django_user_model, semantic_fields):
  ds, key, detail = semantic_fields
  client.force_login(django_user_model.objects.create_superuser(username="semantic_nullability", password="test"))
  dim = initialize_semantic_dimension(name="Test", source_dataset=ds, key_column_ids=[key.pk], attribute_column_ids=[detail.pk])
  hierarchy = SemanticHierarchy.objects.create(dimension=dim, name="Test")
  add_hierarchy_level(hierarchy, name="Key", key_column_ids=[key.pk], label_column_id=detail.pk)
  payload = {"target_column_name": key.target_column_name, "ordinal_position": key.ordinal_position,
    "datatype": key.datatype, "nullable": "on", "lineage_origin": "direct", "pii_level": "none",
    "sensitivity": "public", "active": "on"}
  response = client.post(reverse("targetcolumn_row_edit", kwargs={"parent_pk": ds.pk, "pk": key.pk}), payload, HTTP_HX_REQUEST="true")
  assert "must be declared NOT NULL" in response.content.decode()
  key.refresh_from_db()
  assert not key.nullable
  response = client.post(reverse("targetcolumn_row_toggle", kwargs={"parent_pk": ds.pk, "pk": key.pk}),
    {"field": "nullable"}, HTTP_HX_REQUEST="true")
  assert response.get("HX-Reswap") == "none"
  assert "must be declared NOT NULL" in response.content.decode()
  key.refresh_from_db()
  assert not key.nullable
  # Descriptive uses do not prohibit changing the declaration either way.
  for expected in (False, True):
    response = client.post(reverse("targetcolumn_row_toggle", kwargs={"parent_pk": ds.pk, "pk": detail.pk}),
      {"field": "nullable"}, HTTP_HX_REQUEST="true")
    detail.refresh_from_db()
    assert detail.nullable is expected, response.content.decode()
  key.nullable = True
  with pytest.raises(ValidationError, match="must be declared NOT NULL"):
    key.save(update_fields=["nullable"])
  # Legacy/imported invalid metadata is diagnosed independently at publication.
  TargetColumn.objects.filter(pk=key.pk).update(nullable=True)
  report = validate_semantic_dimension(dim)
  assert {"DIMENSION_KEY_NULLABLE", "HIERARCHY_KEY_NULLABLE"} <= {issue.code for issue in report.issues}
  key.refresh_from_db()
  key.nullable = False
  key.save(update_fields=["nullable"])
  assert validate_semantic_dimension(dim).valid


def test_nullable_fact_mapping_is_allowed_but_nullable_dimension_mapping_is_not(semantic_fields):
  ds, key, detail = semantic_fields
  fact = TargetDataset.objects.create(target_schema=ds.target_schema, target_dataset_name="Fact")
  source = TargetColumn.objects.create(target_dataset=fact, target_column_name="Optional Key", datatype="INTEGER", nullable=True)
  model = SemanticModel.objects.create(name="Test", fact_dataset=fact)
  dim = initialize_semantic_dimension(name="Test", source_dataset=ds, key_column_ids=[key.pk], attribute_column_ids=[])
  relationship = create_semantic_relationship(semantic_model=model, dimension=dim, role="Dimension",
    cardinality="n_to_1", column_pairs=[(source.pk, key.pk)])
  assert validate_semantic_relationship(relationship).valid
  TargetColumn.objects.filter(pk=key.pk).update(nullable=True)
  assert not validate_semantic_relationship(relationship).valid
  with pytest.raises(ValidationError, match="Dimension-side Relationship key.*NOT NULL"):
    create_semantic_relationship(semantic_model=model, dimension=dim, role="Other",
      cardinality="n_to_1", column_pairs=[(source.pk, key.pk)])


def test_ordinary_direct_projection_nullable_declaration_and_toggle(client, django_user_model, semantic_fields):
  import json
  ds, key, detail = semantic_fields
  client.force_login(django_user_model.objects.create_superuser(username="direct_nullability", password="test"))
  upstream = TargetDataset.objects.create(target_schema=TargetSchema.objects.get(short_name="bizcore"), target_dataset_name="bc_nullable_source")
  source = TargetColumn.objects.create(target_dataset=upstream, target_column_name="description", datatype="STRING", nullable=True)
  TargetDatasetInput.objects.create(target_dataset=ds, upstream_target_dataset=upstream, role="primary")
  TargetColumnInput.objects.create(target_column=detail, upstream_target_column=source)
  payload = {"target_column_name": detail.target_column_name, "ordinal_position": detail.ordinal_position,
    "upstream_columns": [source.pk], "datatype": detail.datatype,
    "lineage_origin": "direct", "pii_level": "none", "sensitivity": "public", "active": "on"}
  url = reverse("targetcolumn_row_edit", kwargs={"parent_pk": ds.pk, "pk": detail.pk})
  response = client.post(url, payload, HTTP_HX_REQUEST="true")
  assert "This direct projection may contain NULL" in response.content.decode()
  detail.refresh_from_db()
  assert detail.nullable
  toggle = client.post(reverse("targetcolumn_row_toggle", kwargs={"parent_pk": ds.pk, "pk": detail.pk}),
    {"field": "nullable"}, HTTP_HX_REQUEST="true")
  assert toggle.get("HX-Reswap") == "none"
  assert "This direct projection may contain NULL" in toggle.content.decode()
  detail.refresh_from_db()
  assert detail.nullable
  # A valid expression contract is author-owned, not statically proven non-null.
  payload["portable_expression_editor"] = json.dumps({"version": 1, "expression": {
    "type": "function", "name": "UPPER", "args": [{"type": "column", "name": source.target_column_name}],
  }})
  response = client.post(url, payload, HTTP_HX_REQUEST="true")
  detail.refresh_from_db()
  assert not detail.nullable and detail.portable_expression, response.content.decode()
  payload.pop("portable_expression_editor")
  response = client.post(url, payload, HTTP_HX_REQUEST="true")
  assert "This direct projection may contain NULL" in response.content.decode()
  detail.refresh_from_db()
  assert detail.portable_expression
