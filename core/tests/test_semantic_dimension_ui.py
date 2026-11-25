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

from django.contrib.auth import get_user_model
from django.test import SimpleTestCase, TestCase, override_settings
from django.urls import resolve, reverse


class SemanticDimensionRoutesTests(SimpleTestCase):
  def test_dimension_routes_resolve(self):
    for name, args in (
      ("semantic_dimension_catalog", []),
      ("semantic_dimension_create", []),
      ("semantic_dimension_detail", [1]),
      ("semantic_dimension_edit", [1]),
      ("semantic_dimension_delete", [1]),
      ("semantic_hierarchy_create", [1]),
      ("semantic_hierarchy_edit", [1, 2]),
      ("semantic_hierarchy_detail", [2]),
      ("semantic_hierarchy_add_level", [2]),
      ("semantic_hierarchy_edit_level", [2, 3]),
      ("semantic_hierarchy_level_action", [2, 3]),
    ):
      self.assertIsNotNone(resolve(reverse(name, args=args)).func)


class SemanticDimensionEditorTests(TestCase):
  def setUp(self):
    from metadata.models import TargetDataset, TargetSchema
    from metadata.models import TargetColumn
    self.user = get_user_model().objects.create_superuser(
      username="dimension_editor", email="dimension@example.test", password="test-password",
    )
    self.client.force_login(self.user)
    schema = TargetSchema.objects.get(short_name="serving")
    self.customer = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Customer")
    self.other = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Other Customer")
    self.sk = TargetColumn.objects.create(target_dataset=self.customer, target_column_name="Customer ID", datatype="STRING", system_role="surrogate_key")
    self.bk = TargetColumn.objects.create(target_dataset=self.customer, target_column_name="Customer No", datatype="STRING", system_role="business_key")
    self.label = TargetColumn.objects.create(target_dataset=self.customer, target_column_name="Customer Name", datatype="STRING")
    self.tenant = TargetColumn.objects.create(target_dataset=self.other, target_column_name="Tenant", datatype="STRING", system_role="business_key")
    self.number = TargetColumn.objects.create(target_dataset=self.other, target_column_name="Number", datatype="STRING", system_role="business_key")
    self.url = reverse("semantic_dimension_create")

  def test_initialization_prefers_surrogate_key_without_publishing_attributes(self):
    response = self.client.get(self.url, {"source_dataset": self.customer.pk})
    form = response.context["form"]
    self.assertEqual(form.initial["name"], "Customer")
    self.assertEqual(form.initial["key_columns"], (self.sk.pk,))
    self.assertFalse(form["attribute_columns"].value())
    self.assertEqual(set(dict(form.fields["attribute_columns"].choices)), {self.bk.pk, self.label.pk})
    self.assertIsNone(form["label_column"].value())
    self.assertEqual(form.fields["key_columns"].widget.attrs["class"], "form-check-input")
    self.assertContains(response, 'name="source_dataset"', count=1)
    self.assertNotContains(response, "Suggest Fields")

  def test_dataset_change_preserves_manual_fields_and_suggests_complete_business_key(self):
    response = self.client.get(self.url, {
      "source_dataset": self.other.pk, "previous_dataset": self.customer.pk,
      "name": "My Customer", "description": "My description",
    }, HTTP_HX_REQUEST="true")
    self.assertTemplateUsed(response, "metadata/partials/_dimension_fields.html")
    form = response.context["form"]
    self.assertEqual(form.initial["name"], "My Customer")
    self.assertEqual(form.initial["description"], "My description")
    self.assertFalse(form.initial["active"])
    self.assertEqual(form.initial["key_columns"], (self.tenant.pk, self.number.pk))
    self.assertFalse(form["attribute_columns"].value())
    self.assertIsNone(form["label_column"].value())
    self.assertNotIn(self.sk.pk, dict(form.fields["key_columns"].choices))

  def test_dataset_change_updates_unchanged_suggested_name(self):
    response = self.client.get(self.url, {
      "source_dataset": self.other.pk, "previous_dataset": self.customer.pk,
      "name": "Customer", "active": "on",
    }, HTTP_HX_REQUEST="true")
    self.assertEqual(response.context["form"].initial["name"], "Other Customer")
    self.assertTrue(response.context["form"].initial["active"])

  def test_no_declared_keys_requires_explicit_selection(self):
    self.sk.system_role = ""
    self.sk.save(update_fields=["system_role"])
    self.bk.system_role = ""
    self.bk.save(update_fields=["system_role"])
    response = self.client.get(self.url, {"source_dataset": self.customer.pk})
    self.assertFalse(response.context["form"].initial["key_columns"])
    response = self.client.post(self.url, {
      "source_dataset": self.customer.pk, "name": "Customer", "active": "on",
    })
    self.assertIn("key_columns", response.context["form"].errors)

  def test_save_persists_only_explicit_attributes_and_edit_preserves_dataset(self):
    from metadata.models import SemanticDimension
    response = self.client.post(self.url, {
      "source_dataset": self.customer.pk, "name": "Customer", "active": "on",
      "key_columns": [self.sk.pk], "attribute_columns": [self.bk.pk],
      "label_column": self.label.pk,
    })
    self.assertEqual(response.status_code, 302)
    dimension = SemanticDimension.objects.get(name="Customer")
    self.assertEqual(dimension.label_column_id, self.label.pk)
    self.assertEqual(list(dimension.attributes.values_list("target_column_id", flat=True)), [self.bk.pk])
    edit = reverse("semantic_dimension_edit", args=[dimension.pk])
    response = self.client.get(edit)
    form = response.context["form"]
    self.assertTrue(form.fields["source_dataset"].disabled)
    self.assertEqual(form.initial["attribute_columns"], [self.bk.pk])
    response = self.client.post(edit, {
      "source_dataset": self.other.pk, "name": "Customer Edited", "active": "on",
      "key_columns": [self.sk.pk], "attribute_columns": [],
    })
    self.assertEqual(response.status_code, 302)
    dimension.refresh_from_db()
    self.assertEqual(dimension.source_dataset_id, self.customer.pk)
    self.assertFalse(dimension.attributes.exists())

  def test_invalid_dataset_selection_is_a_form_error(self):
    response = self.client.post(self.url, {"source_dataset": "invalid", "name": "Invalid"})
    self.assertEqual(response.status_code, 200)
    self.assertIn("source_dataset", response.context["form"].errors)

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_dataset_suggestions_require_authoring(self):
    response = self.client.get(self.url, {"source_dataset": self.customer.pk}, HTTP_HX_REQUEST="true")
    self.assertEqual(response.status_code, 403)


  def _create_dimension_for_delete(self):
    from metadata.models import SemanticDimension
    self.client.post(self.url, {
      "source_dataset": self.customer.pk, "name": "Customer", "active": "on",
      "key_columns": [self.sk.pk], "attribute_columns": [self.bk.pk],
      "label_column": self.label.pk,
    })
    return SemanticDimension.objects.get(name="Customer")

  def test_dimension_delete_removes_owned_metadata_but_preserves_serving(self):
    from metadata.models import SemanticDimension, SemanticHierarchy, SemanticHierarchyLevel
    dimension = self._create_dimension_for_delete()
    hierarchy = SemanticHierarchy.objects.create(dimension=dimension, name="Customer Hierarchy")
    level = SemanticHierarchyLevel.objects.create(hierarchy=hierarchy, name="Customer", ordinal_position=1)
    level.key_components.create(target_column=self.sk)
    url = reverse("semantic_dimension_delete", args=[dimension.pk])
    detail = self.client.get(reverse("semantic_dimension_detail", args=[dimension.pk]))
    self.assertContains(detail, url)
    self.assertEqual(self.client.get(url).status_code, 405)
    self.assertRedirects(self.client.post(url), reverse("semantic_dimension_catalog"))
    self.assertFalse(SemanticDimension.objects.filter(pk=dimension.pk).exists())
    self.assertFalse(SemanticHierarchy.objects.filter(pk=hierarchy.pk).exists())
    self.assertFalse(SemanticHierarchyLevel.objects.filter(pk=level.pk).exists())
    self.customer.refresh_from_db()
    self.sk.refresh_from_db()
    self.bk.refresh_from_db()
    self.label.refresh_from_db()

  def test_dimension_delete_blocked_by_relationship(self):
    from metadata.models import SemanticModel, SemanticRelationship
    dimension = self._create_dimension_for_delete()
    model = SemanticModel.objects.create(name="Sales", fact_dataset=self.other)
    relationship = SemanticRelationship.objects.create(
      semantic_model=model, dimension=dimension, role="Customer", cardinality="n_to_1",
    )
    detail_url = reverse("semantic_dimension_detail", args=[dimension.pk])
    url = reverse("semantic_dimension_delete", args=[dimension.pk])
    detail = self.client.get(detail_url)
    self.assertTrue(detail.context["delete_blocked"])
    self.assertNotContains(detail, url)
    self.assertRedirects(self.client.post(url), detail_url)
    dimension.refresh_from_db()
    relationship.refresh_from_db()

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_dimension_delete_forbidden_outside_authoring(self):
    from metadata.models import SemanticDimension
    dimension = SemanticDimension.objects.create(name="Customer", source_dataset=self.customer)
    url = reverse("semantic_dimension_delete", args=[dimension.pk])
    self.assertEqual(self.client.post(url).status_code, 403)
    dimension.refresh_from_db()

  def test_dimension_delete_requires_permission(self):
    from django.contrib.auth.models import Permission
    dimension = self._create_dimension_for_delete()
    self.user.is_superuser = False
    self.user.user_permissions.add(Permission.objects.get(codename="view_semanticdimension"))
    self.user.save(update_fields=["is_superuser"])
    url = reverse("semantic_dimension_delete", args=[dimension.pk])
    self.assertNotContains(self.client.get(reverse("semantic_dimension_detail", args=[dimension.pk])), url)
    self.assertEqual(self.client.post(url).status_code, 403)
    dimension.refresh_from_db()


  def test_bound_serving_dataset_is_excluded_even_when_dimension_is_retired(self):
    from metadata.models import SemanticDimension
    dimension = self._create_dimension_for_delete()
    dimension.active = False
    dimension.save()
    response = self.client.get(self.url, {"source_dataset": self.customer.pk}, HTTP_HX_REQUEST="true")
    form = response.context["form"]
    self.assertNotIn(self.customer, form.fields["source_dataset"].queryset)
    self.assertIn(self.other, form.fields["source_dataset"].queryset)
    self.assertFalse(form.initial.get("key_columns"))
    response = self.client.post(self.url, {
      "source_dataset": self.customer.pk, "name": "Duplicate", "key_columns": [self.sk.pk],
    })
    self.assertIn("source_dataset", response.context["form"].errors)
    self.assertEqual(SemanticDimension.objects.filter(source_dataset=self.customer).count(), 1)
    dimension.delete()
    response = self.client.get(self.url)
    self.assertIn(self.customer, response.context["form"].fields["source_dataset"].queryset)

  def test_dimension_dataset_uniqueness_is_enforced_by_database(self):
    from django.db import IntegrityError, transaction
    from metadata.models import SemanticDimension
    self._create_dimension_for_delete()
    with self.assertRaises(IntegrityError), transaction.atomic():
      SemanticDimension.objects.create(name="Duplicate", source_dataset=self.customer)

  def test_dimension_catalog_omits_separator_without_description(self):
    self._create_dimension_for_delete()
    response = self.client.get(reverse("semantic_dimension_catalog"))
    self.assertNotContains(response, "Customer · </div>")
    self.assertContains(response, "Customer</div></a>")
