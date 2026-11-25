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
from django.test import TestCase, override_settings
from django.urls import reverse

from metadata.models import SemanticDomain


class SemanticCatalogUITests(TestCase):
  def setUp(self):
    self.user = get_user_model().objects.create_superuser(
      username="semantic_editor", email="semantic@example.test", password="test-password",
    )
    self.client.force_login(self.user)

  def test_domain_form_requires_csrf_post_and_saves(self):
    response = self.client.post(reverse("semantic_domain_create"), {
      "name": "Sales Analytics", "description": "Sales reporting", "active": "on",
    })
    self.assertRedirects(response, reverse("semantic_catalog"))
    self.assertTrue(SemanticDomain.objects.filter(name="Sales Analytics").exists())

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_target_runtime_rejects_metadata_edits(self):
    response = self.client.get(reverse("semantic_domain_create"))
    self.assertEqual(response.status_code, 403)

  def test_catalog_is_accessible_with_view_permissions(self):
    response = self.client.get(reverse("semantic_catalog"))
    self.assertEqual(response.status_code, 200)

  def test_model_form_has_serving_only_fact_dataset_queryset(self):
    from metadata.views_semantic import SemanticModelForm
    form = SemanticModelForm()
    self.assertFalse(form.fields["fact_dataset"].queryset.exclude(
      target_schema__short_name="serving",
    ).exists())

  def test_empty_domain_can_be_deleted_using_post(self):
    domain = SemanticDomain.objects.create(name="Unused Domain")
    url = reverse("semantic_domain_delete", args=[domain.pk])
    catalog = self.client.get(reverse("semantic_catalog"))
    self.assertContains(catalog, url)
    self.assertEqual(self.client.get(url).status_code, 405)
    self.assertRedirects(self.client.post(url), reverse("semantic_catalog"))
    self.assertFalse(SemanticDomain.objects.filter(pk=domain.pk).exists())

  def test_domain_with_semantic_model_cannot_be_deleted(self):
    from metadata.models import SemanticModel, TargetDataset, TargetSchema
    schema = TargetSchema.objects.get(short_name="serving")
    fact = TargetDataset.objects.create(target_schema=schema, target_dataset_name="sv_sales")
    domain = SemanticDomain.objects.create(name="Sales")
    model = SemanticModel.objects.create(domain=domain, name="Sales Model", fact_dataset=fact)
    url = reverse("semantic_domain_delete", args=[domain.pk])
    catalog = self.client.get(reverse("semantic_catalog"))
    self.assertContains(catalog, "Remove assigned Semantic Models before deleting this Domain.")
    self.assertRedirects(self.client.post(url), reverse("semantic_catalog"))
    self.assertTrue(SemanticDomain.objects.filter(pk=domain.pk).exists())
    model.refresh_from_db()
    self.assertEqual(model.domain_id, domain.pk)

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_domain_delete_forbidden_outside_authoring(self):
    domain = SemanticDomain.objects.create(name="Unused Domain")
    response = self.client.post(reverse("semantic_domain_delete", args=[domain.pk]))
    self.assertEqual(response.status_code, 403)
    self.assertTrue(SemanticDomain.objects.filter(pk=domain.pk).exists())

  def test_domain_delete_requires_delete_permission(self):
    from django.contrib.auth.models import Permission
    domain = SemanticDomain.objects.create(name="Unused Domain")
    self.user.is_superuser = False
    self.user.user_permissions.add(Permission.objects.get(codename="view_semanticdomain"))
    self.user.user_permissions.add(Permission.objects.get(codename="view_semanticmodel"))
    self.user.save(update_fields=["is_superuser"])
    response = self.client.post(reverse("semantic_domain_delete", args=[domain.pk]))
    self.assertEqual(response.status_code, 403)
    self.assertTrue(SemanticDomain.objects.filter(pk=domain.pk).exists())
