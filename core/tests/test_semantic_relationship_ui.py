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

from django.test import SimpleTestCase, TestCase
from django.contrib.auth import get_user_model
from django.urls import resolve, reverse

from metadata.models import SemanticDimension, SemanticModel, TargetColumn, TargetDataset, TargetSchema
from metadata.services.semantic_relationships import relationship_name_issues


class SemanticRelationshipRoutesTests(SimpleTestCase):
  def test_relationship_routes_resolve(self):
    for name, args in (
      ("semantic_relationship_create", [1]),
      ("semantic_relationship_detail", [1, 2]),
      ("semantic_relationship_edit", [1, 2]),
    ):
      self.assertIsNotNone(resolve(reverse(name, args=args)).func)


class SemanticRelationshipEditorTests(TestCase):
  def setUp(self):
    user = get_user_model().objects.create_superuser(username="relationship_editor", password="test-password")
    self.client.force_login(user)
    schema = TargetSchema.objects.get(short_name="serving")
    fact = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Sales")
    self.model = SemanticModel.objects.create(name="Sales", fact_dataset=fact)
    self.sources = [TargetColumn.objects.create(target_dataset=fact, target_column_name=name, datatype="STRING") for name in ("Company", "Customer No")]
    dataset = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Customer")
    self.dimension = SemanticDimension.objects.create(name="Customer", source_dataset=dataset)
    self.keys = [TargetColumn.objects.create(target_dataset=dataset, target_column_name=name, datatype="STRING", nullable=False) for name in ("Tenant", "Number")]
    for key in self.keys:
      self.dimension.key_components.create(target_column=key)
    self.url = reverse("semantic_relationship_create", args=[self.model.pk])

  def payload(self, role=""):
    return {"dimension": self.dimension.pk, "role": role, "cardinality": "n_to_1",
            **{f"fact_key_for_{key.pk}": source.pk for key, source in zip(self.keys, self.sources)}}

  def test_htmx_and_complete_composite_mapping_without_role(self):
    response = self.client.get(self.url, {"dimension": self.dimension.pk, "role": "", "cardinality": "n_to_1"}, HTTP_HX_REQUEST="true")
    self.assertTemplateUsed(response, "metadata/partials/_relationship_fields.html")
    self.assertContains(response, 'name="dimension"', count=1)
    self.assertNotContains(response, "Use Dimension")
    self.assertEqual(len(response.context["mapping_fields"]), 2)
    response = self.client.post(self.url, self.payload())
    self.assertEqual(response.status_code, 302)
    relationship = self.model.relationships.get()
    self.assertEqual(relationship.role, "")
    self.assertEqual(relationship.analytical_name, "Customer")
    self.assertEqual(set(relationship.components.values_list("source_column_id", "target_column_id")),
                     {(source.pk, key.pk) for key, source in zip(self.keys, self.sources)})

  def test_second_relationship_requires_explicit_roles_on_both(self):
    self.assertEqual(self.client.post(self.url, self.payload()).status_code, 302)
    response = self.client.post(self.url, self.payload("Bill-to"))
    self.assertEqual(response.status_code, 200)
    self.assertContains(response, "Assign distinct business roles")
    relationship = self.model.relationships.get()
    edit = reverse("semantic_relationship_edit", args=[self.model.pk, relationship.pk])
    self.assertEqual(self.client.post(edit, self.payload("Sold-to")).status_code, 302)
    self.assertEqual(self.client.post(self.url, self.payload("Bill-to")).status_code, 302)
    self.assertEqual(self.model.relationships.count(), 2)

  def test_multiple_unroled_dimensions_in_same_model(self):
    self.assertEqual(self.client.post(self.url, self.payload()).status_code, 302)
    schema = self.model.fact_dataset.target_schema
    dataset = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Product")
    dimension = SemanticDimension.objects.create(name="Product", source_dataset=dataset)
    key = TargetColumn.objects.create(target_dataset=dataset, target_column_name="Product ID", datatype="STRING", nullable=False)
    dimension.key_components.create(target_column=key)
    response = self.client.post(self.url, {"dimension": dimension.pk, "role": "", "cardinality": "n_to_1", f"fact_key_for_{key.pk}": self.sources[0].pk})
    self.assertEqual(response.status_code, 302)
    self.assertEqual(self.model.relationships.filter(role="").count(), 2)

  def test_effective_names_are_unique_case_insensitively(self):
    self.assertTrue(relationship_name_issues([(1, "Customer", ""), (2, "Product", "customer")]))
    self.assertFalse(relationship_name_issues([(1, "Customer", ""), (2, "Product", "")]))
